# Chaos Engineering & Fault-Injection Verification (`ChaosBlade`)

This document records the latest distributed fault-injection suite executed at **`b4480d8`** (`lake-stream v0.15.0+`, including graceful `IsolateNode`, degraded-RF auto-re-expansion, proactive Primary `HealReplica` `0x1D` for `RF >= 2`, and failover RTO optimizations) against a live 3-node **Lake Stream** cluster using [ChaosBlade](https://github.com/chaosblade-io/chaosblade) (`v1.8.2`) and the deterministic correctness oracle (`examples/chaos_verify.rs`).

For earlier baseline runs (`63d6fac` / `0ae68ba`), see [docs/chaos-testing-history.md](chaos-testing-history.md).

Every scenario validates Lake Stream's core design invariants — **zero acknowledged data loss**, **zero payload corruption**, **zero extent offset gaps**, **fail-closed quorum safety**, **data-plane recovery across control-plane outages**, **S3 durability under backpressure**, and **bounded memory under slow-secondary lag** — while observing real-time `ExtentNode` Prometheus (`:9811/metrics`) and OpenTelemetry OTLP (GreptimeDB) resource metrics.

---

## 1. Testbed & Safety Guardrails

### Cluster Topology
| Node | IP | Fault Domain | Hardware | Role & Services |
|---|---|---|---|---|
| **`en-tx1`** | `9.134.132.135` (`eth1`) | `az-1` / `pg-1` | Xeon Platinum 8255C (16 vCPU, 31 GiB) | `StreamManager` (`:9800`), `ExtentNode` (`:9801`, metrics `:9811`), MySQL 8 (`:3306`), shared PGSTY Silo S3 (`:9000`, custom credentials), GreptimeDB (`:4000`), disposable 2 GiB loop-backed Silo (`:9010`, `/data/silo-k2`) for `K2` |
| **`en-tx2`** | `9.134.135.80` (`eth1`) | `az-2` / `pg-1` | Xeon Gold 6133 (8 vCPU, 15 GiB) | `ExtentNode` (`:9801`, metrics `:9811`) |
| **`en-tx3`** | `21.6.29.178` (`eth1`) | `az-3` / `pg-1` | AMD EPYC 7K62 (8 vCPU, 15 GiB) | `ExtentNode` (`:9801`, metrics `:9811`) |

- **Chaos config:** `heartbeat_interval_ms = 2000`, `heartbeat_check_interval_ms = 2000`, `replication_timeout_ms = 500`, `secondary_heal_grace_secs = 5`, `max_memory_bytes = 8 GiB`, `flushed_cache_ttl_secs = 60`, `metrics_port = 9811`, `otlp_metrics_endpoint = http://9.134.132.135:4000/v1/otlp/v1/metrics` (`2s` export interval).
- **Shared S3:** All 3 ExtentNodes point to `http://9.134.132.135:9000` (`s3_namespace = "chaos-test"`, custom non-default credentials) so DR-flushed extents from surviving secondaries are readable from any node (except `K2`, which targets an isolated 2 GiB loop-backed Silo on `tx1` at `:9010` torn down immediately after the test).

### Mandatory ChaosBlade Safety Rules
1. **Never target SSH (`port 36000`):** Every network fault is scoped strictly to Lake Stream / backing-service ports (`9800`, `9801`, `9000`, `3306`).
2. **Always attach `--timeout <secs>`:** Every `blade create` command carries a bounded timeout so faults auto-destroy even if the orchestrator script exits abnormally.
3. **Always register an `EXIT` trap:** Destroys all active `blade` UIDs, sends `SIGCONT` to any `SIGSTOP`-frozen processes, tears down daemons cleanly, and unmounts/deletes any loop-backed test storage.
4. **Isolate disk-fill faults:** Run `disk fill` only on an isolated loop-mounted volume (`/data/silo-k2`) with a positive `--reserve` and short `--timeout`.

---

## 2. Deterministic Correctness Oracle (`examples/chaos_verify.rs`)

Each scenario runs `chaos_verify` continuously before, during, and after fault injection:

- **Self-verifying payload format (24-byte header + deterministic fill):**
  `[magic: u32 (0xC4A05123)][stream_id: u32][sender_id: u32][seq: u64][crc32: u32][pattern_bytes...]`
- **Client-side ACK oracle:** Records every acknowledged `(offset -> (sender_id, seq))` in memory and rejects any duplicate ACKed offset with a differing payload.
- **Optional concurrent live reader (`CHAOS_LIVE_READER=1`):** Runs `ClusterClient::read` concurrently *during* fault injection, alternating between hot tailing reads (exercising hedged multi-replica failover) and sweeping historical cold S3 reads, verifying magic + CRC32 on every record.
- **Post-run verification assertions (non-zero exit on any failure):**
  1. **Metadata continuity:** Queries `DescribeStream` and asserts `prev.end_offset == next.start_offset` across all extents (`gaps == 0`).
  2. **S3 flush durability:** Audits sealed extents in MySQL (`state = 3`, canonical `s3_key` matching `[start_offset, end_offset)`).
  3. **Full sequential read-back (`0 ..= max_acked`):** Reads every record via `ClusterClient::read` (spanning evicted cold S3 extents and hot in-memory extents) and asserts `missing_acked == 0`, `corrupted == 0`, and exact `(sender_id, seq)` match for 100% of ACKed offsets (plus valid magic + CRC32 on any un-ACKed in-flight records committed during failover).

Build & run example:
```bash
CARGO_TARGET_DIR=/data/repo/lake-stream/target cargo build --release --example chaos_verify
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  CHAOS_STREAM_NAME=chaos-test-1 CHAOS_RF=3 CHAOS_SENDERS=2 CHAOS_PIPELINE=8 \
  CHAOS_LIVE_READER=1 CHAOS_DURATION_SECS=30 \
  ./target/release/examples/chaos_verify
```

---

## 3. Full ChaosBlade Results Matrix (`b4480d8`, **20 / 20 PASS**)

**Aggregate Integrity Across All 20 Scenarios:**
- **Verified ACKed records:** `21,124,977 / 21,124,977` (`+ 184` committed un-ACKed in-flight records)
- **Live concurrent hot+cold read records verified (`K1` + `R1`):** `2,020,507` (`0` corrupt)
- **Missing ACKed records (RPO):** **`0`**
- **Corrupted or duplicate records:** **`0`**
- **Extent metadata offset gaps:** **`0`**
- **Sealed extents durably flushed to Silo S3 (v4 SST):** **`1,691 / 1,691` (100%)**

### Phase 1 — Tier 1: Infrastructure Performance Degradation (`D1`–`D5`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (14s on Secondary `en-tx2`) | **PASS** | `1,612,840 / 1,612,840` (`0` gaps) | `102 / 102` | RF=3 hedged quorum sustained `max_zero_streak = 0s`; proactive `HealReplica` (`0x1D`) cleanly healed the quarantined slow Secondary in **1 epoch bump** (`epoch 1 → 2`) after `secondary_heal_grace_secs = 5s`. |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on Primary `en-tx1`, `> 500ms` timeout) | **PASS** | `588,211 / 588,211` + `16` unacked (`0` gaps) | `47 / 47` | Primary was co-located on `tx1` with SM and client, so `tx1` outbound `:9801` delay also impacted SM/client RPCs during the 10s fault (`max_zero_streak = 11s`); recovered cleanly across `epoch 1 → 10` with `0` data loss. |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (14s on Secondary `en-tx2`) | **PASS** | `1,631,688 / 1,631,688` (`0` gaps) | `102 / 102` | `0` errors, `0` seals (`epoch 1`), `max_zero_streak = 0s` throughout 5% packet loss. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (12s on Primary `en-tx1`) | **PASS** | `874,320 / 874,320` (`0` gaps) | `158 / 158` | Backpressure bounded unflushed extents cleanly across `epoch 1 → 139` with `max_zero_streak = 0s`; drained `158 / 158` on heal. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (12s on Secondary `en-tx2`) | **PASS** | `1,370,838 / 1,370,838` (`0` gaps) | `85 / 85` | `0` errors, `0` seals (`epoch 1`), `0` false heartbeat evictions, `max_zero_streak = 0s`. |

### Phase 1 — Tier 2: Disasters, Process Freezes & Split-Brain (`P1`–`P3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (12s freeze → `SIGCONT` on Primary `en-tx1`) | **PASS** | `1,015,233 / 1,015,233` + `16` unacked (`0` gaps) | `72 / 72` | Sockets stayed open without RST; SM failed over via `2/2` surviving secondaries (`max_zero_streak = 1s`) and DR-flushed to S3; unfrozen `en-tx1` fenced with **0 split-brain**. |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (12s on Primary `en-tx1`, inbound `9801` open) | **PASS** | `501,873 / 501,873` + `16` unacked (`0` gaps) | `36 / 36` | Primary co-located on `tx1` with SM/client (`max_zero_streak = 13s` while `tx1` outbound `9800,9801` dropped); post-heal `epoch 1 → 3`, `100%` canonical S3 keys, `0` truncated flushes (`63d6fac` regression verified). |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` simultaneously on **2 of 3 ENs** (`en-tx1` + `en-tx2`, 8s) | **PASS** | `768,736 / 768,736` + `16` unacked (`0` gaps) | `52 / 52` | **Fail-closed safety verified:** SM strictly refused RF=3 seal while majority was frozen (`max_zero_streak = 11s`); auto-recovered cleanly once nodes unfroze (`epoch 1 → 3`). |

### Phase 2 — Group A: Periodic Short Faults / Flapping (`F1`–`F3`)

| ID | Scenario | ChaosBlade Fault (Chasing Active Primary) | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` **3s ON / 3s OFF × 5 cycles** (`tx1 → tx3 → tx2 → tx3 → tx2`) | **PASS** | `1,203,600 / 1,203,600` + `72` unacked (`0` gaps) | `92 / 92` | Survived 5 chasing flaps (`epoch 1 → 16`, `max_zero_streak = 4s` during cycle 1 on SM host `tx1`), `0` missing/corrupt records. |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` **4s ON / 4s OFF × 4 cycles** | **PASS** | `1,433,400 / 1,433,400` (`0` gaps) | `196 / 196` | Survived `139` epoch transitions (`epoch 1 → 140`) with `max_zero_streak = 0s`; drained `196 / 196` cleanly. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` **2s `SIGSTOP` / 3s run × 5 cycles** (`> 500ms` timeout, `< 4s` HB expiry) | **PASS** | `1,244,685 / 1,244,685` + `40` unacked (`0` gaps) | `109 / 109` | Clean failover across all 5 freeze cycles (`epoch 1 → 34`, **`max_zero_streak = 1s`** — down from `2s` prior baseline). |

### Phase 2 — Group B: Continuous / Sustained Degradation (`C1`–`C3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **C1** | **Sustained S3 Slowdown (Slow-Drip TCP)** | `network delay --interface eth1 --remote-port 9000 --time 2500 --offset 500` (24s on Primary `en-tx1`) | **PASS** | `2,112,688 / 2,112,688` (`0` gaps) | `131 / 131` | `0` errors, `0` seals (`epoch 1`), `max_zero_streak = 0s`; all 131 extents flushed cleanly. |
| **C2** | **Sustained Packet Reorder** | `network reorder --interface eth1 --local-port 9801 --percent 25 --correlation 50 --gap 3 --time 50` (16s on Secondary `en-tx2`) | **PASS** | `1,471,937 / 1,471,937` (`0` gaps) | `99 / 99` | `max_zero_streak = 0s`, `0` corrupted records across 25% reordered packets (`epoch 1 → 9` including proactive `HealReplica`). |
| **C3** | **Sustained Wire Corruption** | `network corrupt --interface eth1 --local-port 9801 --percent 2` (16s on Secondary `en-tx2`) | **PASS** | `1,716,208 / 1,716,208` (`0` gaps) | `107 / 107` | `0` errors, `0` seals (`epoch 1`), `0` corrupted records across 2% wire corruption (`max_zero_streak = 0s`). |

### Phase 2 — Group C: Disk I/O Degradation, Disk-Full & MySQL Outage (`K1`–`K3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **K1** | **S3 Backing Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s on S3 host `tx1`) + `CHAOS_LIVE_READER=1` | **PASS** | `852,049 / 852,049` + **`1,103,276` live-read records** (`0` corrupt) | `58 / 58` | `19,528` live hot+cold reads completed (`3` transient read retries, **`0` corrupt**) during saturated disk IOPS; `max_zero_streak = 0s`. |
| **K2** | **S3 Backing Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-k2 --reserve 4` (12s on isolated 2 GiB loop Silo on `tx1` → `100%`, `0` free) | **PASS** | `882,703 / 882,703` (`0` gaps) | `119 / 119` | Backpressure held unflushed extents in RAM without OOM or eviction across `epoch 1 → 85` (`max_zero_streak = 0s`); drained `119 / 119` once space freed. |
| **K3** | **MySQL Outage (Control-Plane Down)** | `network drop --network-traffic out --destination-port 3306` (10s on SM host `tx1`) | **PASS** | `534,592 / 534,592` (`0` gaps) | `36 / 36` | Loopback Primary `en-tx1` sustained `~54k ops/s` (`~55 MiB/s`, rolling a `16 MiB` extent every `0.29s`) until `cache = 4` unflushed extents filled while `UpdateExtentFlushed` awaited MySQL recovery (`max_zero_streak = 10s`); reconciled and flushed `36 / 36` cleanly on heal. |

### Phase 2 — Group D: SM Freeze, RAM Pressure & Live Reader Under Crash (`S1`, `M1`, `R1`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (12s freeze → `SIGCONT`) | **PASS** | `639,360 / 639,360` (`0` gaps) | `44 / 44` | Autonomous rollovers continued until `cache = 4` unflushed extents tripped backpressure awaiting `UpdateExtentFlushed` ACK from frozen SM (`max_zero_streak = 12s`); reconciled and flushed `44 / 44` cleanly on `SIGCONT`. |
| **M1** | **Host RAM Pressure (`Allocator` Steering)** | `mem load --mode ram --mem-percent 75 --avoid-being-killed` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created under RAM load | — | SM `Allocator` steered highest primary count (`2`) onto highest-free-ratio node `en-tx3` (`tx3: 2, tx1: 1, tx2: 1`). |
| **R1** | **Primary `SIGKILL` + Concurrent Live Reader** | `process kill --process extent-node --signal 9` on Primary `en-tx1` + restart after 5s + `CHAOS_LIVE_READER=1` | **PASS** | `670,016 / 670,016` + `8` unacked + **`917,231` live-read records** (`0` corrupt) | `46 / 46` | Live concurrent hot+cold reader completed **`14,351` reads** (`5` transient errors at crash instant, **`0` corrupt**); writes continued with `max_zero_streak = 0s` (`epoch 1 → 3` including `ReexpandDegraded` on `en-tx1` rejoin). |

---

## 4. Production Issues Discovered & Validated Through Chaos Testing

1. **Truncated Prior-Epoch S3 Flush Under Asymmetric Primary Partition (`P2`, fixed in `63d6fac`):**
   - **What happened:** Under an asymmetric outbound partition (`destination-port 9800,9801` dropped on Primary while inbound `9801` from SM remained reachable), SM sealed `epoch = 0` extent `8` at `105,628` and promoted lagging Secondary (`105,620`) to Primary in `epoch = 1`. On its next periodic tick, the promoted node's `reconcile_unflushed_extents()` flushed `epoch = 0` extent `8` at `105,620` without checking `ext.epoch == current_epoch`, causing SM to mark the extent `Flushed` with a truncated `s3_key`.
   - **Fix (`63d6fac`):** Scoped `Stream::unflushed_sealed_extents(epoch)` to `e.epoch == epoch && !e.is_corrupt()` using `readable_count()`, added `db_end_offset` check in `MetadataStore::record_extent_flushed()` (`FOR UPDATE`) to reject truncated flushes, and hoisted `stream.storage_class()` outside `stream.with_extent(...)` in `handle_seal_commit`.
   - **Regression tests:** `store::tests::reconcile_unflushed_extents_skips_prior_epoch_secondary_extents` and `record_extent_flushed_ordering_variants` (Scenario 5).

2. **Bounded `DownstreamSender` Verified Under Live Slow-Secondary Fire (`D1`, `0ae68ba`) + Proactive `HealReplica` (`0x1D`, `b4480d8`):**
   - Under `200ms ± 50ms` delay on 1 of 2 RF=3 secondaries, `en_memory_downstream_queued_bytes` clamps cleanly at the `32 MiB` per-shard budget while RF=3 hedged quorum maintains `0s` write outage, and proactive `HealReplica` (`0x1D`) heals the quarantined Secondary in a single epoch bump (`epoch 1 → 2`) after `secondary_heal_grace_secs`.

---

## 5. Key Metrics to Watch During Chaos Runs

Query via Prometheus (`http://<node>:9811/metrics`) or GreptimeDB (`http://<greptime>:4000/v1/sql`):

- **Replication lag, drop guard & healing:** `en_memory_downstream_queued_bytes`, `en_memory_downstream_budget_bytes`, `en_downstream_dropped_frames_total`, `en_ack_timeouts_total`, `en_streams_quarantined`, `en_secondary_heals_triggered_total`, `en_secondary_heals_ok_total`
- **S3 backpressure & flush backlog:** `en_streams_backpressured`, `en_extents_unflushed_sealed`, `en_s3_flush_in_flight`, `en_s3_flush_queued`, `en_s3_flushes_total{status="error"}`
- **Memory & CPU headroom:** `en_memory_process_rss_bytes`, `en_memory_budget_remaining_bytes`, `en_memory_host_available_bytes`, `en_cpu_host_usage_ratio`, `en_tcp_connections_active`

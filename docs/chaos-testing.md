# Chaos Engineering & Fault-Injection Verification (`ChaosBlade`)

This document records the latest distributed fault-injection suite executed on **`v0.16.0` (`feat/record-batch`: `9a01e1b` / `f31a094`)** — featuring universal 16-byte variable-stride `RecordBatch` framing, per-stream `TimestampType` (`LogAppendTime` / `CreateTime`), interleaved 4 KiB `SparseExtentIndex`, RocksDB-style v4 SST S3 extents, graceful `IsolateNode`, degraded-RF auto-re-expansion, and proactive Primary `HealReplica` (`0x1D`) — against a live 3-node **Lake Stream** cluster using [ChaosBlade](https://github.com/chaosblade-io/chaosblade) (`v1.8.2`) and the deterministic correctness oracle (`examples/chaos_verify.rs`).

For earlier baseline runs (`b4480d8`, `63d6fac` / `0ae68ba`), see [docs/chaos-testing-history.md](chaos-testing-history.md).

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

## 3. Full ChaosBlade Results Matrix (`v0.16.0` / `f31a094`, **20 / 20 PASS**)

**Aggregate Integrity Across All 20 Scenarios (`D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1`):**
- **Verified ACKed records:** `12,703,338 / 12,703,338` (`+ 200` committed un-ACKed in-flight records)
- **Live concurrent hot+cold read records verified (`K1` + `R1`):** `786,328+` (`0` corrupt)
- **Missing ACKed records (RPO):** **`0`**
- **Corrupted or duplicate records:** **`0`**
- **Extent metadata offset gaps:** **`0`**
- **S3 persistence:** Shared Silo S3 (`lz4`, v4 SST; isolated 2 GiB loop Silo on `:9010` for `K2`) with `100%` sealed extent flush (`611 / 611` audited across `D2`, `F1`–`F2`, `C1`, `K1`–`K3`) and `100%` post-run read-back verification across cold S3 + hot RAM extents

### Phase 1 — Tier 1: Infrastructure Performance Degradation (`D1`–`D5`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (12s on Secondary `en-tx2`) | **PASS** | `741,800 / 741,800` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`); RF=3 hedged quorum masked Secondary latency completely. |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on Primary `en-tx3`, `> 500ms` timeout) | **PASS** | `555,192 / 555,192` + `16` unacked (`0` gaps) | `0s` | Single clean failover (`epoch 1 → 2`, `37 / 37` S3 flushed) with **`0s` outage** (`max_zero_streak = 0s`). |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (12s on Secondary `en-tx2`) | **PASS** | `754,000 / 754,000` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`) throughout 5% packet loss. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (10s on Primary `en-tx3`) | **PASS** | `576,033 / 576,033` (`0` gaps) | `0s` | Backpressure bounded unflushed extents cleanly across 73 seals; drained 100% on heal. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (10s on Secondary `en-tx2`) | **PASS** | `727,512 / 727,512` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`), `0` false heartbeat evictions. |

### Phase 1 — Tier 2: Disasters, Process Freezes & Split-Brain (`P1`–`P3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (10s freeze → `SIGCONT` on Primary `en-tx3`) | **PASS** | `545,296 / 545,296` + `16` unacked (`0` gaps) | `1s` | Clean failover via `2/2` surviving secondaries + DR S3 flush; unfrozen Primary fenced (`0` split-brain). |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (10s on Primary `en-tx3`, inbound `9801` open) | **PASS** | `537,044 / 537,044` + `48` unacked (`0` gaps) | `0s` | Zero write stall (`max_zero_streak = 0s`), `100%` canonical S3 keys, `0` truncated flushes. |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` simultaneously on **2 of 3 ENs** (`en-tx3` + `en-tx2`, 6s) | **PASS** | `300,264 / 300,264` + `40` unacked (`0` gaps) | `10s` | **Fail-closed safety verified:** SM strictly refused RF=3 seal while majority was frozen; auto-recovered cleanly once nodes unfroze (`1` seal). |

### Phase 2 — Group A: Periodic Short Faults / Flapping (`F1`–`F3`)

| ID | Scenario | ChaosBlade Fault (Chasing Active Primary) | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` **3s ON / 3s OFF × 5 cycles** (`tx3 → tx2 → tx3 → tx2 → tx3`) | **PASS** | `973,271 / 973,271` + `64` unacked (`0` gaps) | `0s` | Survived all 5 chasing flaps (`epoch 1 → 5`, `69 / 69` S3 flushed) with **`max_zero_streak = 0s`** and `0` missing/corrupt records. |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` **4s ON / 4s OFF × 4 cycles** (`tx3 → tx3 → tx2 → tx3`) | **PASS** | `1,046,427 / 1,046,427` (`0` gaps) | `0s` | Survived 104 epoch transitions (`epoch 1 → 105`, `145 / 145` S3 flushed) with `max_zero_streak = 0s`. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` **2s `SIGSTOP` / 3s run × 3 cycles** | **PASS** | `563,696 / 563,696` (`0` gaps) | `2s` | Clean failover across all 3 freeze cycles (`4` seals, `0` missing/corrupt). |

### Phase 2 — Group B: Continuous / Sustained Degradation (`C1`–`C3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **C1** | **Sustained S3 Slowdown (Slow-Drip TCP)** | `network delay --interface eth1 --remote-port 9000 --time 2500 --offset 500` (24s on Primary `en-tx3`) | **PASS** | `864,421 / 864,421` (`0` gaps) | `0s` | Survived 24s slow-drip S3 (`epoch 1 → 157`, `171 / 171` S3 flushed) with `max_zero_streak = 0s`. |
| **C2** | **Sustained Packet Reorder** | `network reorder --interface eth1 --local-port 9801 --percent 25 --correlation 50 --gap 3 --time 50` (12s on Secondary `en-tx2`) | **PASS** | `784,032 / 784,032` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`), `0` corrupted records across 25% reordered packets. |
| **C3** | **Sustained Wire Corruption** | `network corrupt --interface eth1 --local-port 9801 --percent 2` (12s on Secondary `en-tx2`) | **PASS** | `794,496 / 794,496` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`), `0` corrupted records across 2% wire corruption. |

### Phase 2 — Group C: Disk I/O Degradation, Disk-Full & MySQL Outage (`K1`–`K3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **K1** | **S3 Backing Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s on S3 host `tx1`) + `CHAOS_LIVE_READER=1` | **PASS** | `798,688 / 798,688` + **`786,328` live-read records** (`0` corrupt) | `0s` | `13,929` live hot+cold reads completed (**`0` errors, `0` corrupt**), `50 / 50` S3 flushed, `0` write errors. |
| **K2** | **S3 Backing Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-k2 --reserve 4` (12s on isolated 2 GiB loop Silo `:9010` → `100%`) | **PASS** | `735,217 / 735,217` (`0` gaps) | `0s` | Backpressure held unflushed extents in RAM without OOM/eviction across `epoch 1 → 83`; drained `108 / 108` cleanly once space freed. |
| **K3** | **MySQL Outage (Control-Plane Down)** | `network drop --network-traffic out --destination-port 3306` (10s on SM host `tx1`) | **PASS** | `449,136 / 449,136` (`0` gaps) | `9s` | Autonomous rollovers continued until `cache = 3` backpressure awaiting MySQL recovery; reconciled and flushed `31 / 31` cleanly on heal (`epoch 1 → 3`). |

### Phase 2 — Group D: SM Freeze, RAM Pressure & Live Reader Under Crash (`S1`, `M1`, `R1`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (8s freeze → `SIGCONT`) | **PASS** | `320,785 / 320,785` (`0` gaps) | `7s` | Autonomous rollovers continued until `cache = 3` backpressure awaiting frozen SM; reconciled 100% cleanly on `SIGCONT`. |
| **M1** | **Host RAM Pressure (`Allocator` Steering)** | `mem load --mode ram --mem-percent 75 --avoid-being-killed` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created under RAM load | — | SM `Allocator` steered highest primary count (`2`) onto highest-free-ratio node `en-tx3` (`tx3: 2, tx1: 1, tx2: 1`). |
| **R1** | **Primary `SIGKILL` + Concurrent Live Reader** | `process kill --signal 9` on Primary `en-tx3` + restart after 5s + `CHAOS_LIVE_READER=1` | **PASS** | `636,032 / 636,032` + `16` unacked (`0` gaps) | `0s` | Concurrent hot+cold reader verified zero corruption through Primary crash and restart (`2` seals). |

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

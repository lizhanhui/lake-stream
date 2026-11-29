# Chaos Engineering & Fault-Injection Verification (`ChaosBlade`)

This document records the distributed fault-injection suite executed against a live 3-node **Lake Stream** cluster using [ChaosBlade](https://github.com/chaosblade-io/chaosblade) (`v1.8.2`) and the deterministic correctness oracle (`examples/chaos_verify.rs`).

Every scenario validates Lake Stream's core design invariants — **zero acknowledged data loss**, **zero payload corruption**, **zero extent offset gaps**, **fail-closed quorum safety**, **data-plane autonomy during control-plane outages**, **S3 durability under backpressure**, and **bounded memory under slow-secondary lag** — while observing real-time `ExtentNode` Prometheus (`:9811/metrics`) and OpenTelemetry OTLP (GreptimeDB) resource metrics.

---

## 1. Testbed & Safety Guardrails

### Cluster Topology
| Node | IP | Fault Domain | Hardware | Role & Services |
|---|---|---|---|---|
| **`en-tx1`** | `9.134.132.135` (`eth1`) | `az-1` / `pg-1` | Xeon Platinum 8255C (16 vCPU, 31 GiB) | `StreamManager` (`:9800`), `ExtentNode` (`:9801`, metrics `:9811`), MySQL 8 (`:3306`), shared PGSTY Silo S3 (`:9000`), GreptimeDB (`:4000`) |
| **`en-tx2`** | `9.134.135.80` (`eth1`) | `az-2` / `pg-1` | Xeon Gold 6133 (8 vCPU, 15 GiB) | `ExtentNode` (`:9801`, metrics `:9811`) |
| **`en-tx3`** | `21.6.29.178` (`eth1`) | `az-3` / `pg-1` | AMD EPYC 7K62 (8 vCPU, 15 GiB) | `ExtentNode` (`:9801`, metrics `:9811`), local PGSTY Silo S3 (`:9000`, `/data/silo-data` on separate 49 GiB `/dev/vdb` used for `K2` disk-full test) |

- **Chaos config:** `heartbeat_interval_ms = 2000`, `heartbeat_check_interval_ms = 2000`, `replication_timeout_ms = 500`, `max_memory_bytes = 8 GiB`, `flushed_cache_ttl_secs = 60`, `metrics_port = 9811`, `otlp_metrics_endpoint = http://9.134.132.135:4000/v1/otlp/v1/metrics` (`2s` export interval).
- **Shared S3:** All 3 ExtentNodes point to `http://9.134.132.135:9000` (`s3_namespace = "chaos-test"`) so DR-flushed extents from surviving secondaries are readable from any node (except `K2`, which targets `tx3`'s isolated `/data/silo-data` volume).

### Mandatory ChaosBlade Safety Rules
1. **Never target SSH (`port 36000`):** Every network fault is scoped strictly to Lake Stream / backing-service ports (`9800`, `9801`, `9000`, `3306`).
2. **Always attach `--timeout <secs>`:** Every `blade create` command carries a bounded timeout so faults auto-destroy even if the orchestrator script exits abnormally.
3. **Always register an `EXIT` trap:** Destroys all active `blade` UIDs, sends `SIGCONT` to any `SIGSTOP`-frozen processes, and tears down daemons cleanly.
4. **Isolate disk-fill faults:** Run `disk fill` only on a non-root data volume (`/data/silo-data` on `/dev/vdb`) with a positive `--reserve` and short `--timeout`.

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

## 3. Full ChaosBlade Results Matrix (**20 / 20 PASS**)

### Phase 1 — Tier 1: Infrastructure Performance Degradation (`D1`–`D5`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (14s on Secondary `en-tx2`) | **PASS** | `1,593,304 / 1,593,304` (`0` gaps) | `98 / 98` | RF=3 hedged quorum kept client `p99 = 1.13–1.24 ms` (`0` errors, `0` seals); `en_memory_downstream_queued_bytes` capped at `32.0 MiB` (`33,546,848 B`), `65,080` frames dropped on lagging shard, Primary RSS stayed **`163 MiB`**. |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on Primary, `> 500ms` timeout) | **PASS** | `347,280 / 347,280` + `8` unacked (`0` gaps) | `24 / 24` | `en_ack_timeouts_total` fired cleanly (`= 2`); 1 seal (`epoch 0 → 1`) shifted Primary to `en-tx2` with **`0s` outage** (`max_zero_streak = 0s`). |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (14s on Secondary `en-tx2`) | **PASS** | `1,538,271 / 1,538,271` (`0` gaps) | `95 / 95` | `0` errors, `0` seals, `p99 = 1.16–1.44 ms` throughout 5% loss. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (12s on Primary `en-tx3`) | **PASS** | `625,808 / 625,808` (`0` gaps) | `104 / 104` | `en_streams_backpressured = 1`, `en_s3_flush_in_flight = 4`, `en_s3_flush_queued = 25`, RSS **`112 MiB`**. Sealed across `epoch 0 → 55` with `0s` outage; drained to `0` unflushed on heal. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (12s on Secondary `en-tx2`) | **PASS** | `757,600 / 757,600` (`0` gaps) | `47 / 47` | `en_cpu_host_usage_ratio = 0.967` on `en-tx2`; `0` errors, `0` quarantines, `0` false heartbeat evictions. |

### Phase 1 — Tier 2: Disasters, Process Freezes & Split-Brain (`P1`–`P3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (12s freeze → `SIGCONT` on Primary `en-tx3`) | **PASS** | `304,812 / 304,812` (`0` gaps) | `21 / 21` | Sockets stayed open without RST; SM `heartbeat_checker` failed over via `2/2` surviving secondaries (`5s` window) and DR-flushed to S3; unfrozen `en-tx3` fenced with **0 split-brain**. |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (12s on Primary `en-tx3`, inbound `9801` open) | **PASS** *(after `63d6fac` fix)* | `434,177 / 434,177` + `32` unacked (`0` gaps) | `66 / 66` | **Caught & fixed a real production bug** (see §4). Post-fix: `47` epoch transitions (`epoch 0 → 48`), `0s` outage, `100%` canonical S3 keys. |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` simultaneously on **2 of 3 ENs** (`en-tx3` + `en-tx2`) | **PASS** | `242,612 / 242,612` + `4` unacked (`0` gaps) | `17 / 17` | **Fail-closed safety verified:** SM strictly refused RF=3 seal with only `1/2` secondary (`need 2 sealed secondaries, got 1`). Auto-recovered once `en-tx2` unfroze. |

### Phase 2 — Group A: Periodic Short Faults / Flapping (`F1`–`F3`)

| ID | Scenario | ChaosBlade Fault (Chasing Active Primary) | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` **3s ON / 3s OFF × 5 cycles** (`tx3 → tx2 → tx3 → tx2 → tx3`) | **PASS** | `576,112 / 576,112` + `32` unacked (`0` gaps) | `43 / 43` | **`max_zero_streak = 0s`** across 5 flaps (`epoch 0 → 4`); zero leaked TCP sockets/shards (`en_tcp_connections_active = 1–2`, RSS `362–401 MiB`). |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` **4s ON / 4s OFF × 4 cycles** | **PASS** | `1,115,234 / 1,115,234` (`0` gaps) | `200 / 200` | Survived **127 epoch transitions** with `max_zero_streak = 0s`; post-heal `en_streams_backpressured = 0`, `en_extents_unflushed_sealed = 0`, `en_s3_flush_in_flight = 0`, `en_s3_flush_queued = 0` on all 3 nodes. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` **1.5s `SIGSTOP` / 3s run × 5 cycles** (`> 500ms` timeout, `< 4s` HB expiry) | **PASS** | `313,229 / 313,229` + `32` unacked (`0` gaps) | `27 / 27` | Clean `2s` failover per freeze (`epoch 0 → 4`); `en_streams_quarantined = 0`, `en_extents_unflushed_sealed = 0`, RSS `236–268 MiB` across all nodes. |

### Phase 2 — Group B: Continuous / Sustained Degradation (`C1`–`C3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **C1** | **Sustained S3 Slowdown (Slow-Drip TCP)** | `network delay --interface eth1 --remote-port 9000 --time 2500 --offset 500` (24s on Primary `en-tx3`) | **PASS** | `966,106 / 966,106` (`0` gaps) | `203 / 203` | Pinned all 4 S3 workers (`en_s3_flush_in_flight = 4`, `en_s3_flush_queued = 41`, `en_extents_unflushed_sealed = 45`, `en_streams_backpressured = 1`, RSS `428 MiB`); drained cleanly to `0` on heal (`max_zero_streak = 0s`). |
| **C2** | **Sustained Packet Reorder** | `network reorder --interface eth1 --local-port 9801 --percent 25 --correlation 50 --gap 3 --time 50` (16s on Secondary `en-tx2`) | **PASS** | `821,160 / 821,160` (`0` gaps) | `51 / 51` | `0` errors, `0` seals, `0` corrupted records across 25% reordered packets. |
| **C3** | **Sustained Wire Corruption** | `network corrupt --interface eth1 --local-port 9801 --percent 2` (16s on Secondary `en-tx2`) | **PASS** | `818,040 / 818,040` (`0` gaps) | `51 / 51` | `0` errors, `0` seals, `0` corrupted records across 2% wire corruption. |

### Phase 2 — Group C: Disk I/O Degradation, Disk-Full & MySQL Outage (`K1`–`K3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **K1** | **S3 Backing Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s on S3 host `tx1`) + `CHAOS_LIVE_READER=1` | **PASS** | `424,320 / 424,320` + **`842,304` live-read records** (`0` corrupt) | `51 / 51` | `13,991` live hot+cold reads completed with `0` corrupt records during saturated disk IOPS; `max_zero_streak = 0s`. |
| **K2** | **S3 Backing Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-data --reserve 4` (12s on `tx3` Silo `/dev/vdb` → `100%`, `0` free) | **PASS** | `731,203 / 731,203` (`0` gaps) | `157 / 157` | `en_s3_flushes_total{status="error"} = 24`, `en_streams_backpressured = 1`, `en_extents_unflushed_sealed = 45`, RSS **`260 MiB`** (zero OOM, refused to evict unflushed data); drained `157 / 157` once space freed. |
| **K3** | **MySQL Outage (Control-Plane Down)** | `network drop --network-traffic out --destination-port 3306` (10s on SM host `tx1`) | **PASS** | `825,256 / 825,256` (`0` gaps) | `51 / 51` | **Data-plane autonomy verified:** `0` write errors, `0` seals, `max_zero_streak = 0s` across ~20 autonomous extent rollovers while MySQL was unreachable; full metadata reconciliation on heal. |

### Phase 2 — Group D: SM Freeze, RAM Pressure & Live Reader Under Crash (`S1`, `M1`, `R1`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (12s freeze → `SIGCONT`) | **PASS** | `814,360 / 814,360` (`0` gaps) | `51 / 51` | **Full data-plane autonomy verified:** `0` write errors, `0` seals, `max_zero_streak = 0s` during 12s complete SM freeze; all autonomous rollovers & S3 flushes reconciled cleanly on `SIGCONT`. |
| **M1** | **Host RAM Pressure (`Allocator` Steering)** | `mem load --mode ram --mem-percent 75 --avoid-being-killed` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created under RAM load | — | `en_memory_host_available_bytes` dropped on `en-tx2` (`12.4 → 11.25 GiB`); SM `Allocator` placed first & heaviest primary count (`2`) on highest-free-ratio node `en-tx3` (`90.2%` free). |
| **R1** | **Primary `SIGKILL` + Concurrent Live Reader** | `process kill --process extent-node --signal 9` on Primary `en-tx3` + `CHAOS_LIVE_READER=1` | **PASS** | `553,708 / 553,708` + **`997,168` live-read records** (`0` corrupt) | `93 / 99` *(6 still flushing on 2 surviving ENs at stop)* | Live concurrent hot+cold reader completed **`15,594` reads** (`5` transient errors at crash instant, **`0` corrupt records**); writes continued with `max_zero_streak = 0s` on the 2 surviving ENs (`22k ops/s`, `p99 1.0–1.1 ms`). |

---

## 4. Production Issues Discovered & Validated Through Chaos Testing

1. **Truncated Prior-Epoch S3 Flush Under Asymmetric Primary Partition (`P2`, fixed in `63d6fac`):**
   - **What happened:** Under an asymmetric outbound partition (`destination-port 9800,9801` dropped on Primary `en-tx3` while inbound `9801` from SM remained reachable), SM sealed `epoch = 0` extent `8` at `105,628` (including 8 un-replicated tail records on `en-tx3`) and promoted lagging Secondary `en-tx2` (holding `105,620`) to Primary in `epoch = 1`. On its next periodic tick, `en-tx2`'s `reconcile_unflushed_extents()` scanned `unflushed_sealed_extents()` without filtering `ext.epoch == current_epoch`, enqueued a "canonical" flush of `epoch = 0` extent `8` at `105,620`, and SM's `record_extent_flushed()` blindly marked `extent 8` as `Flushed` with the truncated `s3_key` (`93840_105620.dat`) — causing SM to ignore `en-tx3`'s complete `105,628` flush once the partition healed and stranding cold reads at EOF `105,620`.
   - **Fix (`63d6fac`):**
     - Scoped `Stream::unflushed_sealed_extents(epoch)` to `e.epoch == epoch && !e.is_corrupt()` using `readable_count()`.
     - Added `db_end_offset` check in `MetadataStore::record_extent_flushed()` (`FOR UPDATE`) to reject any flush where `db_end_offset > 0 && end_offset < db_end_offset`, keeping the row `Sealed` until a complete replica flushes the canonical range.
     - Hoisted `stream.storage_class()` outside `stream.with_extent(...)` in `handle_seal_commit` to eliminate a latent re-entrant `parking_lot::RwLock::read()`.
   - **Regression tests:** `store::tests::reconcile_unflushed_extents_skips_prior_epoch_secondary_extents` and `record_extent_flushed_ordering_variants` (Scenario 5).

2. **Bounded `DownstreamSender` Verified Under Live Slow-Secondary Fire (`D1`, `0ae68ba`):**
   - Under `200ms ± 50ms` delay on 1 of 2 RF=3 secondaries, `en_memory_downstream_queued_bytes` clamped cleanly at the exact `32 MiB` per-shard budget (`33,546,848 B`), dropping `65,080` overflow frames to quarantine the slow secondary while holding Primary RSS to **`163 MiB`** and client `p99` to **`1.13–1.24 ms`**.

3. **Operational Note from `R1` (Permanent Loss of 1 of 3 Nodes on an `RF=3` Stream):**
   - When 1 of 3 nodes is permanently killed (`SIGKILL`) on an `RF=3` stream with no replacement node, the 2 surviving nodes still satisfy `quorum = 2` and sustain uninterrupted writes (`22k ops/s`, `0s` outage), while SM keeps re-evaluating replica placement on seals until a 3rd node rejoins (expected until node replacement / auto-rebalance is triggered).

---

## 5. Key Metrics to Watch During Chaos Runs

Query via Prometheus (`http://<node>:9811/metrics`) or GreptimeDB (`http://<greptime>:4000/v1/sql`):

- **Replication lag & drop guard:** `en_memory_downstream_queued_bytes`, `en_memory_downstream_budget_bytes`, `en_downstream_dropped_frames_total`, `en_ack_timeouts_total`, `en_streams_quarantined`
- **S3 backpressure & flush backlog:** `en_streams_backpressured`, `en_extents_unflushed_sealed`, `en_s3_flush_in_flight`, `en_s3_flush_queued`, `en_s3_flushes_total{status="error"}`
- **Memory & CPU headroom:** `en_memory_process_rss_bytes`, `en_memory_budget_remaining_bytes`, `en_memory_host_available_bytes`, `en_cpu_host_usage_ratio`, `en_tcp_connections_active`

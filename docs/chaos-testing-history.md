# Chaos Engineering & Fault-Injection History

This archive preserves earlier ChaosBlade fault-injection verification reports superseded by newer runs. For the **latest ChaosBlade verification results**, see [docs/chaos-testing.md](chaos-testing.md).

---

## Baseline ChaosBlade Verification (`63d6fac` / `0ae68ba`, **20 / 20 PASS**, Superseded by `b4480d8`)

Executed against a live 3-node Lake Stream cluster (`tx.dev`, `tx2.dev`, `tx3.dev`) using ChaosBlade `v1.8.2` and `examples/chaos_verify.rs`, prior to graceful decommissioning (`IsolateNode`), degraded-RF auto-re-expansion, proactive Primary self-healing (`HealReplica` `0x1D`), and the `b4480d8` RTO optimizations.

### Phase 1 — Tier 1: Infrastructure Performance Degradation (`D1`–`D5`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (14s on Secondary `en-tx2`) | **PASS** | `1,593,304 / 1,593,304` (`0` gaps) | `98 / 98` | RF=3 hedged quorum kept client `p99 = 1.13–1.24 ms` (`0` errors, `0` seals); `en_memory_downstream_queued_bytes` capped at `32.0 MiB` (`33,546,848 B`), `65,080` frames dropped on lagging shard, Primary RSS stayed **`163 MiB`**. |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on Primary `en-tx3`, `> 500ms` timeout) | **PASS** | `347,280 / 347,280` + `8` unacked (`0` gaps) | `24 / 24` | `en_ack_timeouts_total` fired cleanly (`= 2`); 1 seal (`epoch 0 → 1`) shifted Primary to `en-tx2` with **`0s` outage** (`max_zero_streak = 0s`). |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (14s on Secondary `en-tx2`) | **PASS** | `1,538,271 / 1,538,271` (`0` gaps) | `95 / 95` | `0` errors, `0` seals, `p99 = 1.16–1.44 ms` throughout 5% loss. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (12s on Primary `en-tx3`) | **PASS** | `625,808 / 625,808` (`0` gaps) | `104 / 104` | `en_streams_backpressured = 1`, `en_s3_flush_in_flight = 4`, `en_s3_flush_queued = 25`, RSS **`112 MiB`**. Sealed across `epoch 0 → 55` with `0s` outage; drained to `0` unflushed on heal. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (12s on Secondary `en-tx2`) | **PASS** | `757,600 / 757,600` (`0` gaps) | `47 / 47` | `en_cpu_host_usage_ratio = 0.967` on `en-tx2`; `0` errors, `0` quarantines, `0` false heartbeat evictions. |

### Phase 1 — Tier 2: Disasters, Process Freezes & Split-Brain (`P1`–`P3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (12s freeze → `SIGCONT` on Primary `en-tx3`) | **PASS** | `304,812 / 304,812` (`0` gaps) | `21 / 21` | Sockets stayed open without RST; SM `heartbeat_checker` failed over via `2/2` surviving secondaries (`5s` window) and DR-flushed to S3; unfrozen `en-tx3` fenced with **0 split-brain**. |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (12s on Primary `en-tx3`, inbound `9801` open) | **PASS** *(after `63d6fac` fix)* | `434,177 / 434,177` + `32` unacked (`0` gaps) | `66 / 66` | Caught & fixed truncated prior-epoch S3 flush (`63d6fac`). Post-fix: `47` epoch transitions (`epoch 0 → 48`), `0s` outage, `100%` canonical S3 keys. |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` simultaneously on **2 of 3 ENs** (`en-tx3` + `en-tx2`) | **PASS** | `242,612 / 242,612` + `4` unacked (`0` gaps) | `17 / 17` | Fail-closed safety verified: SM strictly refused RF=3 seal with only `1/2` secondary (`need 2 sealed secondaries, got 1`). Auto-recovered once `en-tx2` unfroze. |

### Phase 2 — Group A: Periodic Short Faults / Flapping (`F1`–`F3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` **3s ON / 3s OFF × 5 cycles** | **PASS** | `576,112 / 576,112` + `32` unacked (`0` gaps) | `43 / 43` | `max_zero_streak = 0s` across 5 flaps (`epoch 0 → 4`); zero leaked sockets (`en_tcp_connections_active = 1–2`, RSS `362–401 MiB`). |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` **4s ON / 4s OFF × 4 cycles** | **PASS** | `1,115,234 / 1,115,234` (`0` gaps) | `200 / 200` | Survived `127` epoch transitions with `max_zero_streak = 0s`; drained cleanly to `0` unflushed on all 3 nodes. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` **1.5s `SIGSTOP` / 3s run × 5 cycles** | **PASS** | `313,229 / 313,229` + `32` unacked (`0` gaps) | `27 / 27` | Clean `2s` failover per freeze (`epoch 0 → 4`); `en_streams_quarantined = 0`, RSS `236–268 MiB`. |

### Phase 2 — Group B: Continuous / Sustained Degradation (`C1`–`C3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **C1** | **Sustained S3 Slowdown** | `network delay --interface eth1 --remote-port 9000 --time 2500 --offset 500` (24s on Primary `en-tx3`) | **PASS** | `966,106 / 966,106` (`0` gaps) | `203 / 203` | Pinned all 4 S3 workers (`en_s3_flush_in_flight = 4`, `en_s3_flush_queued = 41`, RSS `428 MiB`); drained cleanly to `0` on heal (`max_zero_streak = 0s`). |
| **C2** | **Sustained Packet Reorder** | `network reorder --interface eth1 --local-port 9801 --percent 25 --correlation 50 --gap 3 --time 50` (16s on Secondary `en-tx2`) | **PASS** | `821,160 / 821,160` (`0` gaps) | `51 / 51` | `0` errors, `0` seals, `0` corrupted records across 25% reordered packets. |
| **C3** | **Sustained Wire Corruption** | `network corrupt --interface eth1 --local-port 9801 --percent 2` (16s on Secondary `en-tx2`) | **PASS** | `818,040 / 818,040` (`0` gaps) | `51 / 51` | `0` errors, `0` seals, `0` corrupted records across 2% wire corruption. |

### Phase 2 — Group C & D: Disk, MySQL, SM Freeze, RAM Pressure & Live Reader (`K1`–`K3`, `S1`, `M1`, `R1`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations & Metrics |
|---|---|---|---|---:|---:|---|
| **K1** | **S3 Backing Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s on `tx1`) + `CHAOS_LIVE_READER=1` | **PASS** | `424,320 / 424,320` + `842,304` live-read (`0` corrupt) | `51 / 51` | `13,991` live hot+cold reads completed with `0` corrupt records; `max_zero_streak = 0s`. |
| **K2** | **S3 Backing Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-data --reserve 4` (12s on `tx3` Silo `/dev/vdb`) | **PASS** | `731,203 / 731,203` (`0` gaps) | `157 / 157` | `en_s3_flushes_total{status="error"} = 24`, `en_streams_backpressured = 1`, RSS `260 MiB`; drained `157 / 157` once space freed. |
| **K3** | **MySQL Outage** | `network drop --network-traffic out --destination-port 3306` (10s on SM host `tx1`) | **PASS** | `825,256 / 825,256` (`0` gaps) | `51 / 51` | `0` write errors, `0` seals, `max_zero_streak = 0s` across ~20 autonomous rollovers while MySQL was unreachable. |
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (12s freeze → `SIGCONT`) | **PASS** | `814,360 / 814,360` (`0` gaps) | `51 / 51` | `0` write errors, `0` seals, `max_zero_streak = 0s` during 12s complete SM freeze. |
| **M1** | **Host RAM Pressure (`Allocator` Steering)** | `mem load --mode ram --mem-percent 75 --avoid-being-killed` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created under RAM load | — | `Allocator` placed highest primary count (`2`) on highest-free-ratio node `en-tx3`. |
| **R1** | **Primary `SIGKILL` + Live Reader** | `process kill --process extent-node --signal 9` on Primary `en-tx3` + `CHAOS_LIVE_READER=1` | **PASS** | `553,708 / 553,708` + `997,168` live-read (`0` corrupt) | `93 / 99` *(6 flushing at stop)* | `15,594` live reads (`5` transient errors at crash instant, `0` corrupt); `max_zero_streak = 0s`. |

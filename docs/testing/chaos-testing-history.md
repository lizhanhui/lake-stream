# Chaos Engineering & Fault-Injection History

This archive preserves earlier ChaosBlade fault-injection verification reports superseded by newer runs. For the **latest ChaosBlade verification results**, see [docs/testing/chaos-testing.md](chaos-testing.md).

---

## `v0.17.0` Baseline ChaosBlade Verification (`f31a094`, **20 / 20 PASS**, Superseded by `v0.23.0` / `f8b636d`)

Executed against a live 3-node Lake Stream cluster (`tx.dev`, `tx2.dev`, `tx3.dev`) at `v0.17.0` (`feat/record-batch`: `9a01e1b` / `f31a094`, universal 16-byte variable-stride `RecordBatch` framing, per-stream `TimestampType`, interleaved 4 KiB `SparseExtentIndex`, RocksDB-style v4 SST S3 extents, graceful `IsolateNode`, degraded-RF auto-re-expansion, and proactive Primary `HealReplica` `0x1D`).

**Aggregate Integrity (`20 / 20 PASS`):** `12,703,338 / 12,703,338` verified ACKed records (`+ 200` committed un-ACKed), `786,328+` live concurrent hot+cold read records (`0` corrupt), `0` missing (`RPO = 0`), `0` gaps, `100%` sealed v4 SST extents flushed to Silo S3 (`611 / 611` audited across `D2`, `F1`–`F2`, `C1`, `K1`–`K3`).

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (12s on Secondary `en-tx2`) | **PASS** | `741,800 / 741,800` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`); RF=3 hedged quorum masked Secondary latency completely. |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on Primary `en-tx3`, `> 500ms` timeout) | **PASS** | `555,192 / 555,192` + `16` unacked (`0` gaps) | `0s` | Single clean failover (`epoch 1 → 2`, `37 / 37` S3 flushed) with **`0s` outage** (`max_zero_streak = 0s`). |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (12s on Secondary `en-tx2`) | **PASS** | `754,000 / 754,000` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`) throughout 5% packet loss. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (10s on Primary `en-tx3`) | **PASS** | `576,033 / 576,033` (`0` gaps) | `0s` | Backpressure bounded unflushed extents cleanly across 73 seals; drained 100% on heal. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (10s on Secondary `en-tx2`) | **PASS** | `727,512 / 727,512` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`), `0` false heartbeat evictions. |
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (10s freeze → `SIGCONT` on Primary `en-tx3`) | **PASS** | `545,296 / 545,296` + `16` unacked (`0` gaps) | `1s` | Clean failover via `2/2` surviving secondaries + DR S3 flush; unfrozen Primary fenced (`0` split-brain). |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (10s on Primary `en-tx3`, inbound `9801` open) | **PASS** | `537,044 / 537,044` + `48` unacked (`0` gaps) | `0s` | Zero write stall (`max_zero_streak = 0s`), `100%` canonical S3 keys, `0` truncated flushes. |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` simultaneously on **2 of 3 ENs** (`en-tx3` + `en-tx2`, 6s) | **PASS** | `300,264 / 300,264` + `40` unacked (`0` gaps) | `10s` | **Fail-closed safety verified:** SM strictly refused RF=3 seal while majority was frozen; auto-recovered cleanly once nodes unfroze (`1` seal). |
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` **3s ON / 3s OFF × 5 cycles** (`tx3 → tx2 → tx3 → tx2 → tx3`) | **PASS** | `973,271 / 973,271` + `64` unacked (`0` gaps) | `0s` | Survived all 5 chasing flaps (`epoch 1 → 5`, `69 / 69` S3 flushed) with **`max_zero_streak = 0s`** and `0` missing/corrupt records. |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` **4s ON / 4s OFF × 4 cycles** (`tx3 → tx3 → tx2 → tx3`) | **PASS** | `1,046,427 / 1,046,427` (`0` gaps) | `0s` | Survived 104 epoch transitions (`epoch 1 → 105`, `145 / 145` S3 flushed) with `max_zero_streak = 0s`. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` **2s `SIGSTOP` / 3s run × 3 cycles** | **PASS** | `563,696 / 563,696` (`0` gaps) | `2s` | Clean failover across all 3 freeze cycles (`4` seals, `0` missing/corrupt). |
| **C1** | **Sustained S3 Slowdown (Slow-Drip TCP)** | `network delay --interface eth1 --remote-port 9000 --time 2500 --offset 500` (24s on Primary `en-tx3`) | **PASS** | `864,421 / 864,421` (`0` gaps) | `0s` | Survived 24s slow-drip S3 (`epoch 1 → 157`, `171 / 171` S3 flushed) with `max_zero_streak = 0s`. |
| **C2** | **Sustained Packet Reorder** | `network reorder --interface eth1 --local-port 9801 --percent 25 --correlation 50 --gap 3 --time 50` (12s on Secondary `en-tx2`) | **PASS** | `784,032 / 784,032` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`), `0` corrupted records across 25% reordered packets. |
| **C3** | **Sustained Wire Corruption** | `network corrupt --interface eth1 --local-port 9801 --percent 2` (12s on Secondary `en-tx2`) | **PASS** | `794,496 / 794,496` (`0` gaps) | `0s` | `0` errors, `0` seals (`epoch 1`), `0` corrupted records across 2% wire corruption. |
| **K1** | **S3 Backing Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s on S3 host `tx1`) + `CHAOS_LIVE_READER=1` | **PASS** | `798,688 / 798,688` + **`786,328` live-read records** (`0` corrupt) | `0s` | `13,929` live hot+cold reads completed (**`0` errors, `0` corrupt**), `50 / 50` S3 flushed, `0` write errors. |
| **K2** | **S3 Backing Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-k2 --reserve 4` (12s on isolated 2 GiB loop Silo `:9010` → `100%`) | **PASS** | `735,217 / 735,217` (`0` gaps) | `0s` | Backpressure held unflushed extents in RAM without OOM/eviction across `epoch 1 → 83`; drained `108 / 108` cleanly once space freed. |
| **K3** | **MySQL Outage (Control-Plane Down)** | `network drop --network-traffic out --destination-port 3306` (10s on SM host `tx1`) | **PASS** | `449,136 / 449,136` (`0` gaps) | `9s` | Autonomous rollovers continued until `cache = 3` backpressure awaiting MySQL recovery; reconciled and flushed `31 / 31` cleanly on heal (`epoch 1 → 3`). |
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (8s freeze → `SIGCONT`) | **PASS** | `320,785 / 320,785` (`0` gaps) | `7s` | Autonomous rollovers continued until `cache = 3` backpressure awaiting frozen SM; reconciled 100% cleanly on `SIGCONT`. |
| **M1** | **Host RAM Pressure (`Allocator` Steering)** | `mem load --mode ram --mem-percent 75 --avoid-being-killed` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created under RAM load | — | SM `Allocator` steered highest primary count (`2`) onto highest-free-ratio node `en-tx3` (`tx3: 2, tx1: 1, tx2: 1`). |
| **R1** | **Primary `SIGKILL` + Concurrent Live Reader** | `process kill --signal 9` on Primary `en-tx3` + restart after 5s + `CHAOS_LIVE_READER=1` | **PASS** | `636,032 / 636,032` + `16` unacked (`0` gaps) | `0s` | Concurrent hot+cold reader verified zero corruption through Primary crash and restart (`2` seals). |

---

## `v0.15.0+` Baseline ChaosBlade Verification (`b4480d8`, **20 / 20 PASS**, Superseded by `v0.17.0` / `f31a094`)

Executed against a live 3-node Lake Stream cluster (`tx.dev`, `tx2.dev`, `tx3.dev`) at `b4480d8` (`lake-stream v0.15.0+`, including graceful `IsolateNode`, degraded-RF auto-re-expansion, proactive Primary `HealReplica` `0x1D`, and failover RTO optimizations; prior to universal 16-byte `RecordBatch` framing and per-stream `TimestampType`).

**Aggregate Integrity (`20 / 20 PASS`):** `21,124,977 / 21,124,977` verified ACKed records (`+ 184` committed un-ACKed), `2,020,507` live concurrent hot+cold read records (`0` corrupt), `0` missing (`RPO = 0`), `0` gaps, `1,691 / 1,691` (`100%`) sealed v4 SST extents flushed to Silo S3.

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | S3 Flushed | Key Observations |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (14s on `en-tx2`) | **PASS** | `1,612,840 / 1,612,840` (`0` gaps) | `102 / 102` | `max_zero_streak = 0s`; proactive `HealReplica` healed quarantined Secondary in 1 epoch bump (`1 → 2`). |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on `en-tx1`) | **PASS** | `588,211 / 588,211` + `16` unacked | `47 / 47` | Recovered across `epoch 1 → 10` with `0` data loss (`max_zero_streak = 11s` due to SM/client co-location). |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (14s on `en-tx2`) | **PASS** | `1,631,688 / 1,631,688` | `102 / 102` | `0` errors, `0` seals (`epoch 1`), `max_zero_streak = 0s`. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (12s on `en-tx1`) | **PASS** | `874,320 / 874,320` | `158 / 158` | Backpressure across `epoch 1 → 139`, `max_zero_streak = 0s`; drained `158 / 158`. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (12s on `en-tx2`) | **PASS** | `1,370,838 / 1,370,838` | `85 / 85` | `0` errors, `0` seals, `0` false heartbeat evictions, `max_zero_streak = 0s`. |
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (12s on `en-tx1`) | **PASS** | `1,015,233 / 1,015,233` + `16` unacked | `72 / 72` | `max_zero_streak = 1s`; DR-flushed; unfrozen Primary fenced (`0` split-brain). |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (12s on `en-tx1`) | **PASS** | `501,873 / 501,873` + `16` unacked | `36 / 36` | `100%` canonical S3 keys, `0` truncated flushes (`epoch 1 → 3`). |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` on 2 of 3 ENs (8s) | **PASS** | `768,736 / 768,736` + `16` unacked | `52 / 52` | Fail-closed safety verified (`max_zero_streak = 11s`); auto-recovered (`epoch 1 → 3`). |
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` 3s ON / 3s OFF × 5 | **PASS** | `1,203,600 / 1,203,600` + `72` unacked | `92 / 92` | Survived 5 chasing flaps (`epoch 1 → 16`, `max_zero_streak = 4s`). |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` 4s ON / 4s OFF × 4 | **PASS** | `1,433,400 / 1,433,400` | `196 / 196` | `epoch 1 → 140`, `max_zero_streak = 0s`, drained `196 / 196`. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` 2s / 3s × 5 | **PASS** | `1,244,685 / 1,244,685` + `40` unacked | `109 / 109` | Clean failover across 5 freezes (`epoch 1 → 34`, `max_zero_streak = 1s`). |
| **C1** | **Sustained S3 Slowdown** | `network delay --remote-port 9000 --time 2500 --offset 500` (24s) | **PASS** | `2,112,688 / 2,112,688` | `131 / 131` | `0` errors, `0` seals (`epoch 1`), `max_zero_streak = 0s`. |
| **C2** | **Sustained Packet Reorder** | `network reorder --local-port 9801 --percent 25 --gap 3 --time 50` (16s) | **PASS** | `1,471,937 / 1,471,937` | `99 / 99` | `max_zero_streak = 0s`, `0` corrupt (`epoch 1 → 9`). |
| **C3** | **Sustained Wire Corruption** | `network corrupt --local-port 9801 --percent 2` (16s) | **PASS** | `1,716,208 / 1,716,208` | `107 / 107` | `0` errors, `0` seals (`epoch 1`), `0` corrupt, `max_zero_streak = 0s`. |
| **K1** | **S3 Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s) + `CHAOS_LIVE_READER=1` | **PASS** | `852,049` + `1,103,276` live-read | `58 / 58` | `19,528` live hot+cold reads (`0` corrupt), `max_zero_streak = 0s`. |
| **K2** | **S3 Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-k2 --reserve 4` (12s) | **PASS** | `882,703 / 882,703` | `119 / 119` | Backpressure across `epoch 1 → 85` (`max_zero_streak = 0s`); drained `119 / 119`. |
| **K3** | **MySQL Outage** | `network drop --destination-port 3306` (10s) | **PASS** | `534,592 / 534,592` | `36 / 36` | Backpressured at `cache = 4` (`max_zero_streak = 10s`); reconciled `36 / 36` on heal. |
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (12s) | **PASS** | `639,360 / 639,360` | `44 / 44` | Backpressured at `cache = 4` (`max_zero_streak = 12s`); reconciled `44 / 44` on `SIGCONT`. |
| **M1** | **Host RAM Pressure (`Allocator`)** | `mem load --mode ram --mem-percent 75` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created | — | Steered highest primary count (`2`) onto `en-tx3`. |
| **R1** | **Primary `SIGKILL` + Live Reader** | `process kill --signal 9` on `en-tx1` + restart + `CHAOS_LIVE_READER=1` | **PASS** | `670,016` + `8` unacked + `917,231` live-read | `46 / 46` | `14,351` live reads (`0` corrupt), `max_zero_streak = 0s` (`epoch 1 → 3`). |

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

---

## Archived before the 2026-12-19 UTC qualification

Snapshot of [chaos-testing.md](chaos-testing.md) at `375b3ff`, retained verbatim below. Its dates, environment, measurements and references to the latest version are historical.

# Chaos Engineering & Fault-Injection Verification (`ChaosBlade`)

This document records the latest distributed fault-injection suite executed on **`v0.23.0` (`develop @ f8b636d`)** — featuring the lock-free single-writer stream pipeline (`StreamWriterCell` + `ArcSwap<StreamView>`), persisted `epoch_transition` state machine, universal 16-byte variable-stride `RecordBatch` framing, per-stream `TimestampType` (`LogAppendTime` / `CreateTime`), interleaved 4 KiB `SparseExtentIndex`, RocksDB-style v4 SST S3 extents on a dedicated `s3-io` runtime, per-core `quanta`-timed metrics, graceful `IsolateNode`, degraded-RF auto-re-expansion, and proactive Primary `HealReplica` (`0x1D`) — against a live 3-node **Lake Stream** cluster using [ChaosBlade](https://github.com/chaosblade-io/chaosblade) (`v1.8.2`) and the deterministic correctness oracle (`examples/chaos_verify.rs`).

For earlier baseline runs (`v0.17.0` / `f31a094`, `b4480d8`, `63d6fac` / `0ae68ba`), see [docs/testing/chaos-testing-history.md](chaos-testing-history.md).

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
  2. **Flush observation:** `METADATA_CHECK` counts sealed extents and `Flushed` entries with an `s3_key` via `DescribeStream`. This is not a direct object read or a guarantee that every sealed extent has flushed. For recovery-specific object checks, see [the JournalS3 cases](sla.md#62-procedure).
  3. **Full sequential read-back (`0 ..= max_acked`):** Reads every record via `ClusterClient::read` (spanning evicted cold S3 extents and hot in-memory extents) and asserts `missing_acked == 0`, `corrupted == 0`, and exact `(sender_id, seq)` match for 100% of ACKed offsets (plus valid magic + CRC32 on any un-ACKed in-flight records committed during failover).

**Current harness acceptance:** a single `CHAOS_VERIFY_RESULT: PASS` is necessary but not sufficient. Require one each of `WRITE_DONE`, `METADATA_CHECK` and `READ_VERIFY`, nonempty metadata, and a positive unique ACK count matching both sides of `verified_acked`. Missing integrity counters, conflicting verdicts, differing-payload duplicates, gaps, corruption or missing ACKs fail the case. `K1` and `R1` must also report successful live reads with at least one record. A dry run checks orchestration only; the historical matrix below is not evidence for a new release.

Build & run example:
```bash
CARGO_TARGET_DIR=/data/repo/lake-stream/target cargo build --release --example chaos_verify
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  CHAOS_STREAM_NAME=chaos-test-1 CHAOS_RF=3 CHAOS_SENDERS=2 CHAOS_PIPELINE=8 \
  CHAOS_LIVE_READER=1 CHAOS_DURATION_SECS=30 \
  ./target/release/examples/chaos_verify
```

---

## 3. Full ChaosBlade Results Matrix (`v0.23.0` / `f8b636d`, **20 / 20 PASS**)

**Aggregate Integrity Across All 20 Scenarios (`D1`–`D5`, `P1`–`P3`, `F1`–`F3`, `C1`–`C3`, `K1`–`K3`, `S1`, `M1`, `R1`):**
- **Verified ACKed records:** **`21,625,205 / 21,625,205`** (`+ 432` committed un-ACKed in-flight records — **`+70%`** higher throughput than `v0.17.0`'s `12.70M` over identical durations)
- **Live concurrent hot+cold read records verified (`K1` + `R1`):** **`2,248,957`** (`1,224,058` in `K1` + `1,024,899` in `R1`, **`0` corrupt**)
- **Missing ACKed records (RPO):** **`0`**
- **Corrupted or duplicate records:** **`0`**
- **Extent metadata offset gaps:** **`0`**
- **S3 persistence:** Shared Silo S3 (`lz4`, v4 SST; isolated 2 GiB loop Silo on `:9010` for `K2`) with **`1,732 / 1,732` (`100%`)** sealed extents durably flushed with canonical `s3_key`s and `100%` post-run read-back verification across cold S3 + hot RAM extents

### Phase 1 — Tier 1: Infrastructure Performance Degradation (`D1`–`D5`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **D1** | **Slow Secondary Link** | `network delay --interface eth1 --local-port 9801 --time 200 --offset 50` (14s on Secondary `en-tx2`) | **PASS** | `1,637,432 / 1,637,432` (`0` gaps) | `0s` | Single proactive heal (`epoch 1 → 2`, `104 / 104` S3 flushed); RF=3 hedged quorum masked Secondary delay with **`0s` outage**. |
| **D2** | **Latency > Quorum Timeout** | `network delay --interface eth1 --remote-port 9801 --time 650` (10s on Primary `en-tx1`, `> 500ms` timeout) | **PASS** | `612,177 / 612,177` + `16` unacked (`0` gaps) | `11s` | Survived 650ms Primary-side WAN delay (`epoch 1 → 12`, `51 / 51` S3 flushed), `0` missing/corrupt on heal. |
| **D3** | **Secondary Packet Loss** | `network loss --interface eth1 --local-port 9801 --percent 5` (14s on Secondary `en-tx2`) | **PASS** | `1,599,984 / 1,599,984` (`0` gaps) | `0s` | **`0` errors, `0` seals (`epoch 1`)**, `100 / 100` S3 flushed throughout 5% packet loss. |
| **D4** | **Primary S3 Outage** | `network drop --network-traffic out --destination-port 9000` (10s on Primary) | **PASS** | `838,022 / 838,022` (`0` gaps) | `0s` | Backpressure bounded unflushed extents cleanly across `epoch 1 → 130`; drained `149 / 149` S3 flushed on heal. |
| **D5** | **Secondary CPU Saturation** | `cpu fullload --cpu-percent 95` (10s on Secondary `en-tx2`) | **PASS** | `1,437,680 / 1,437,680` (`0` gaps) | `0s` | **`0` errors, `0` seals (`epoch 1`)**, `90 / 90` S3 flushed, `0` false heartbeat evictions. |

### Phase 1 — Tier 2: Disasters, Process Freezes & Split-Brain (`P1`–`P3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **P1** | **Primary Process Freeze (`SIGSTOP`)** | `process stop --process extent-node` (10s freeze → `SIGCONT` on Primary) | **PASS** | `1,079,114 / 1,079,114` + `16` unacked (`0` gaps) | `1s` | Clean failover via `2/2` surviving secondaries + DR S3 flush (`77 / 77` flushed); unfrozen Primary fenced (`0` split-brain). |
| **P2** | **Asymmetric Primary Partition** | `network drop --network-traffic out --destination-port 9800,9801` (10s on Primary, inbound `9801` open) | **PASS** | `493,503 / 493,503` + `16` unacked (`0` gaps) | `13s` | Clean failover (`epoch 1 → 3`, `35 / 35` canonical S3 keys), `0` truncated flushes, `0` missing/corrupt. |
| **P3** | **Majority Loss / Double Fault** | `process stop --process extent-node` simultaneously on **2 of 3 ENs** (6s) | **PASS** | `737,400 / 737,400` + `16` unacked (`0` gaps) | `11s` | **Fail-closed safety verified:** SM strictly refused RF=3 seal while majority was frozen; auto-recovered cleanly (`epoch 1 → 4`, `51 / 51` flushed). |

### Phase 2 — Group A: Periodic Short Faults / Flapping (`F1`–`F3`)

| ID | Scenario | ChaosBlade Fault (Chasing Active Primary) | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **F1** | **Periodic Replication Flap** | `network drop --destination-port 9801` **3s ON / 3s OFF × 5 cycles** | **PASS** | `1,045,368 / 1,045,368` + `320` unacked (`0` gaps) | `4s` | Survived all 5 chasing flaps (`epoch 1 → 21`, `89 / 89` S3 flushed) with `0` missing/corrupt records. |
| **F2** | **Periodic S3 Micro-Outages** | `network drop --destination-port 9000` **4s ON / 4s OFF × 4 cycles** | **PASS** | `1,363,383 / 1,363,383` (`0` gaps) | `0s` | Survived 130 epoch transitions (`epoch 1 → 131`, `185 / 185` S3 flushed) with **`max_zero_streak = 0s`**. |
| **F3** | **Hypervisor / GC Micro-Freezes** | `process stop --process extent-node` **2s `SIGSTOP` / 3s run × 3 cycles** | **PASS** | `1,284,179 / 1,284,179` + `40` unacked (`0` gaps) | `1s` | Clean failover across all 3 freeze cycles (`epoch 1 → 31`, `109 / 109` S3 flushed, `0` missing/corrupt). |

### Phase 2 — Group B: Continuous / Sustained Degradation (`C1`–`C3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **C1** | **Sustained S3 Slowdown (Slow-Drip TCP)** | `network delay --interface eth1 --remote-port 9000 --time 2500 --offset 500` (24s on Primary) | **PASS** | `2,162,368 / 2,162,368` (`0` gaps) | `0s` | **`0` errors, `0` seals (`epoch 1`)**, `135 / 135` S3 flushed across 24s slow-drip S3 (**2.5×** higher throughput vs `v0.17.0` with dedicated `s3-io` runtime!). |
| **C2** | **Sustained Packet Reorder** | `network reorder --interface eth1 --local-port 9801 --percent 25 --correlation 50 --gap 3 --time 50` (12s on Secondary `en-tx2`) | **PASS** | `1,719,966 / 1,719,966` (`0` gaps) | `0s` | Single clean heal (`epoch 1 → 2`, `109 / 109` S3 flushed), `0` corrupted records across 25% reordered packets. |
| **C3** | **Sustained Wire Corruption** | `network corrupt --interface eth1 --local-port 9801 --percent 2` (12s on Secondary `en-tx2`) | **PASS** | `1,703,952 / 1,703,952` (`0` gaps) | `0s` | **`0` errors, `0` seals (`epoch 1`)**, `106 / 106` S3 flushed, `0` corrupted records across 2% wire corruption. |

### Phase 2 — Group C: Disk I/O Degradation, Disk-Full & MySQL Outage (`K1`–`K3`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **K1** | **S3 Backing Disk I/O Burn + Live Reader** | `disk burn --read --write --path /data --size 64` (16s on S3 host `tx1`) + `CHAOS_LIVE_READER=1` | **PASS** | `929,174 / 929,174` + **`1,224,058` live-read records** (`0` corrupt) | `0s` | `21,077` live hot+cold reads completed (**`0` corrupt**), `61 / 61` S3 flushed (`epoch 1 → 3`). |
| **K2** | **S3 Backing Disk 100% Full (`ENOSPC`)** | `disk fill --path /data/silo-k2 --reserve 4` (12s on isolated 2 GiB loop Silo `:9010` → `100%`) | **PASS** | `955,110 / 955,110` (`0` gaps) | `0s` | Backpressure held unflushed extents in RAM without OOM/eviction across `epoch 1 → 114`; drained `145 / 145` cleanly once space freed. |
| **K3** | **MySQL Outage (Control-Plane Down)** | `network drop --network-traffic out --destination-port 3306` (10s on SM host `tx1`) | **PASS** | `662,016 / 662,016` (`0` gaps) | `10s` | Autonomous rollovers continued until `cache = 3` backpressure awaiting MySQL recovery; reconciled and flushed `44 / 44` cleanly on heal (`epoch 1 → 2`). |

### Phase 2 — Group D: SM Freeze, RAM Pressure & Live Reader Under Crash (`S1`, `M1`, `R1`)

| ID | Scenario | ChaosBlade Fault | Result | Verified ACKed Records | `max_zero_streak` | Key Observations |
|---|---|---|---|---:|---:|---|
| **S1** | **StreamManager Freeze (`SIGSTOP`)** | `process stop --process stream-manager` (8s freeze → `SIGCONT`) | **PASS** | `676,080 / 676,080` (`0` gaps) | `12s` | Autonomous rollovers continued until `cache = 3` backpressure awaiting frozen SM; reconciled and flushed `44 / 44` cleanly on `SIGCONT` (`epoch 1 → 2`). |
| **M1** | **Host RAM Pressure (`Allocator` Steering)** | `mem load --mode ram --mem-percent 75 --avoid-being-killed` (22s on `en-tx2`) | **PASS** | 4 RF=2 streams created under RAM load | — | SM `Allocator` steered highest primary count (`2`) onto highest-free-ratio node `en-tx3` (`tx3: 2, tx1: 1, tx2: 1`). |
| **R1** | **Primary `SIGKILL` + Concurrent Live Reader** | `process kill --signal 9` on Primary `en-tx1` + restart after 5s + `CHAOS_LIVE_READER=1` | **PASS** | `688,297 / 688,297` + `8` unacked + **`1,024,899` live-read records** (`0` gaps) | `0s` | `16,027` concurrent hot+cold reads verified **`0` corruption** through Primary crash and restart (`epoch 1 → 3`, `48 / 48` S3 flushed). |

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

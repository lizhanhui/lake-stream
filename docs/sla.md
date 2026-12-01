# Lake Stream Service Level Agreement (SLA): Failover, RTO & RPO

This document defines the **Recovery Time Objective (RTO)** and **Recovery Point Objective (RPO)** targets for **Lake Stream**, and records empirical single-node ExtentNode outage and restart failover benchmarks executed across a live 3-host Linux cluster (`tx.dev`, `tx2.dev`, `tx3.dev`) for both **`RF = 2`** and **`RF = 3`**.

---

## 1. RTO & RPO Goals

### 1.1 Recovery Point Objective (RPO)

| Failure Scope | Stream Configuration | RPO Goal | Mechanism & Verification |
|---|---|---|---|
| **Single ExtentNode crash / outage** (`SIGKILL`, `SIGTERM`, power loss, restart) | `RF >= 2`, `StorageClass::S3` or `Memory` | **0 records** (zero acknowledged data loss) | Broadcast quorum ACK (`Primary + RF/2 Secondaries`) before client ACK + intersecting secondary seal quorum (`RF=2: 1/1`, `RF=3: 2/2`) + immediate DR S3 flush. **Verified: `0 / 426,126` ACKed records lost across 24 cluster tests.** |
| **Single AZ / rack outage** | `RF >= 2` across `>= RF` distinct AZs/racks | **0 records** | Hierarchical fault-domain replica spreading (`Allocator::select_fault_domain_diverse`: AZ -> placement group -> host). |
| **Single StreamManager crash** | Multi-SM (`>= 2` instances) + HA MySQL | **0 records** | StreamManager is stateless (all metadata in MySQL); data plane writes continue autonomously during SM failover. |
| **Simultaneous majority / full-cluster RAM loss** (`>= RF/2 + 1` nodes lost concurrently) | `RF >= 2`, `StorageClass::S3` | **`<= flush_interval_secs`** (default **60 s**; tunable to **10–30 s**) | Active extents reside in replicated RAM without local WAL; time-based sealing (`flush_interval_secs`) and size-based rollovers (`min_extent_capacity`–`max_extent_capacity`) bound the unflushed S3 window. |
| **Single ExtentNode crash** | `RF = 1`, `StorageClass::S3` | **`<= flush_interval_secs`** (default **60 s**) | No secondary replica; unflushed active extent is lost on abrupt crash (graceful `SIGTERM` seals and drains to S3 within `shutdown_flush_timeout_secs`). Not recommended for zero-RPO workloads. |

> **Fail-closed safety guarantee:** If fewer than `fallback_seal_quorum(rf) = rf - (rf / 2 + 1) + 1` surviving secondaries respond during a Primary outage (e.g., 2 of 3 nodes down under `RF = 3`), StreamManager refuses to seal and advance the epoch rather than risking silent data loss.

### 1.2 Recovery Time Objective (RTO) — Single ExtentNode Outage & Restart

RTO depends on two configuration profiles:
- **Fast-Failover Profile (Recommended for strict SLA):** `heartbeat_interval_ms = 1000`, `heartbeat_check_interval_ms = 1000`, `replication_timeout_ms = 500`.
- **Default Helm / Code Profile:** `heartbeat_interval_ms = 5000`, `heartbeat_check_interval_ms = 3000`, `replication_timeout_ms = 500`.

| Scenario | RF | Write RTO Goal (Fast Profile) | Write RTO Goal (Default Profile) | Read RTO Goal | Restart / Rejoin Disruption Goal | Governing Mechanism |
|---|---:|---|---|---|---|---|
| **Secondary crash (`SIGKILL`) or graceful stop (`SIGTERM`)** | **3** | **0 ms** *(zero failover pause)* | **0 ms** *(zero failover pause)* | **0 ms** | **0 ms** | Quorum (`2/3`: Primary + 1 Secondary) stays intact; zero epoch bump, zero write errors. |
| **Primary crash (`SIGKILL`) or fast restart — active stream** | **2 / 3** | **<= 100 ms** *(measured 22–38 ms)* | **<= 100 ms** *(measured 23–38 ms)* | **<= 50 ms** | **0 ms** | Fail-fast TCP EOF/RST detection + client-driven `sm.seal()` -> immediate `Connection refused` / `UnknownStream` fallback -> secondary quorum seal -> MySQL bump + parallel `RegisterExtent`. *(Note: silent process freeze / blackhole network partition without RST adds `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT`.)* |
| **Primary graceful stop (`SIGTERM`) — active stream** | **2 / 3** | **<= 100 ms** *(measured 22–29 ms)* | **<= 100 ms** | **<= 50 ms** | **0 ms** | Immediate `Disconnect` marks node `Dead` + fail-fast client socket eviction & `sm.seal()` / route refresh. |
| **Secondary crash (`SIGKILL`, sustained) — active stream** | **2** | **<= 3.0 s** | **<= 11.0 s** | **<= 50 ms** | **0 ms** | Write quorum (`2/2`) halts; bounded by `1.5 * heartbeat_interval_ms + heartbeat_check_interval_ms` (`2.5 s` fast / `10.5 s` default) + ~15 ms seal. |
| **Secondary graceful stop (`SIGTERM`) — active stream** | **2** | **<= 1.5 s** | **<= 3.5 s** | **<= 50 ms** | **0 ms** | Immediate `Disconnect` skips `1.5 * heartbeat_interval_ms`; bounded by `heartbeat_check_interval_ms` + ~15 ms seal. |
| **Secondary fast in-place restart (`< HB expiry`)** | **2** | **<= 1.5 s** | **<= 3.5 s** | **<= 50 ms** | **0 ms** | New `incarnation_id` on `Connect` invalidates old replica immediately on next `heartbeat_checker` tick (`<= heartbeat_check_interval_ms`). |
| **Idle stream proactive failover (no active writer)** | **2 / 3** *(Primary; + Secondary for RF=2)* | **<= 3.0 s** | **<= 11.0 s** | **<= 50 ms** | **0 ms** | SM leader `heartbeat_checker` marks expired node `Dead` and seals in parallel batches of 16 (`1.5 * hb + check + seal`). |
| **StreamManager leader crash (control plane)** | **2 / 3** | **0 ms** *(data plane unaffected)* | **0 ms** *(data plane unaffected)* | **0 ms** | **0 ms** | Control-plane lease handover bounded by `leadership_lease_duration_secs + heartbeat_check_interval_ms` (default **13 s**); existing active streams keep appending autonomously. |

**Recommendation for strict sub-100 ms write availability:** Use **`RF = 3`** for latency-sensitive production streams (eliminating all Secondary-outage write stalls completely and achieving `22–38 ms` Primary failover) together with the **Fast-Failover Profile** (`heartbeat_interval_ms = 1000`, `heartbeat_check_interval_ms = 1000`). Where cost dictates **`RF = 2`**, use the **Fast-Failover Profile** (`<= 3 s` worst-case Secondary crash RTO; `<= 1.5 s` on graceful rolling restart).

---

## 2. Testbed & Methodology

### 2.1 Cluster Topology

Tested on 3 physical/virtual Linux hosts (TencentOS 4, kernel `6.6.98`) on `lake-stream v0.13.0` (release binaries, including the `StreamClient` / `EnClientPool` fail-fast socket closure fix in §5):

| Host | Node ID | IP (`eth1`) | Fault Domain | Hardware | Services | Inter-Host Ping RTT |
|---|---|---|---|---|---|---|
| `root@tx.dev` | `en-tx1` | `9.134.132.135` | `az-1` / `pg-1` | 16 vCPU, 31 GiB RAM | `StreamManager` (`:9800`, health `:9810`), `ExtentNode` (`:9801`, metrics `:9811`), MySQL 8 container (`:3306`), PGSTY Silo S3 container (`:9000`) | — |
| `root@tx2.dev` | `en-tx2` | `9.134.135.80` | `az-2` / `pg-1` | 8 vCPU, 15 GiB RAM | `ExtentNode` (`:9801`, metrics `:9811`) | `0.30 ms` to `tx.dev`, `0.32 ms` to `tx3.dev` |
| `root@tx3.dev` | `en-tx3` | `21.6.29.178` | `az-3` / `pg-1` | 8 vCPU, 15 GiB RAM | `ExtentNode` (`:9801`, metrics `:9811`) | `0.18 ms` to `tx.dev` |

- **S3 persistence:** All 3 ExtentNodes write compressed extents (`s3_compression = "lz4"`, `s3_flush_concurrency = 4`) to the shared PGSTY Silo container at `http://9.134.132.135:9000` (`bucket = "lake-stream-test"`, `s3_namespace = "sla-bench"`, path-style).
- **Extent policy:** `StorageClass::S3`, `min_capacity = 4 MiB`, `max_capacity = 16 MiB`, `cache = 4`, `scale_factor = 2`, `enable_extent_pool = true`.
- **Cluster reset:** Each trial starts on a clean MySQL database (`lake_stream_sla`) and fresh 3-node cluster so initial placement is balanced across all 3 hosts (2 Primaries per ExtentNode across 6 streams).

### 2.2 Measurement Harness (`examples/failover_bench.rs`)

Each scenario creates **6 S3-backed streams** so killing a single ExtentNode simultaneously exercises all roles under realistic mixed placement:
- **`RF = 2` (6 streams):** 2 streams with victim as **Primary**, 2 streams with victim as **Secondary**, and 2 **Unaffected** control streams (validating zero blast radius).
- **`RF = 3` (6 streams):** 2 streams with victim as **Primary** and 4 streams with victim as **Secondary**.

Two modes are measured:
1. **`active` mode (client-perceived Write RTO, Read RTO, and Restart Disruption):**
   - Each stream runs an independent `ClusterClient::append` writer (`1 KiB` CRC32-verified payloads, `2 ms` pacing between ACKs, `10 ms` backoff on exhausted retries) and an independent concurrent `ClusterClient::read` tail reader (`16` records every `15 ms`).
   - **Write RTO** is measured as the maximum inter-ACK gap (`t_first_ok_after_fault - t_last_ok_before_fault`) overlapping the outage window (`~2 ms` resolution, immune to SSH RTT or cross-host clock skew).
   - **Read RTO** is measured as the maximum inter-read-success gap overlapping the outage window.
   - **Restart Disruption** is measured identically over the post-restart window (`RESTART_START .. STOP`) when the killed node boots back up with a new `incarnation_id` and rejoins SM.
2. **`idle` mode (pure control-plane proactive failover):**
   - Writes 64 warmup records to each stream, stops all writers completely, kills the victim node, and polls `DescribeStream` every `20 ms` until every affected stream advances epoch and succeeds a post-failover verification write.
3. **Post-run RPO & S3 durability verification (every single run):**
   - Audits `DescribeStream` extent continuity (`prev.end_offset == next.start_offset`, `gaps == 0`) and S3 flush state (`Flushed` with canonical `s3_key`).
   - Sequentially reads back **100% of records (`0 ..= max_acked`)** across all 6 streams via `ClusterClient::read` (covering both S3-flushed cold extents and in-memory active extents) and asserts `missing_acked == 0`, `corrupted == 0`, `dup_acked == 0`.

Reproduce with:
```bash
cargo build --release --bin stream-manager --bin extent-node --example failover_bench
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  FAILOVER_RF=3 FAILOVER_STREAMS=6 FAILOVER_MODE=active \
  ./target/release/examples/failover_bench
```

---

## 3. Empirical Failover Results (**24 / 24 PASS**)

**Aggregate Integrity Across All 24 Runs:**
- **Verified ACKed records:** `426,126 / 426,126` (`+ 77` committed un-ACKed in-flight records)
- **Live concurrent tail-read records verified:** `1,383,408`
- **Missing ACKed records (RPO):** **`0`**
- **Corrupted or duplicate records:** **`0`**
- **Extent metadata offset gaps:** **`0`**
- **Sealed extents durably flushed to Silo S3:** **`92 / 92` (100%)**
- **Healthy baseline write latency:** `p50 = 0.33–0.44 ms`, `p99 = 0.56–1.34 ms`

### 3.1 Profile A — Fast-Failover Config (`heartbeat_interval = 1000 ms`, `heartbeat_check = 1000 ms`, `replication_timeout = 500 ms`)

#### Active Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart *(3 trials: tx2, tx3, tx1)* | **Primary** | 6 | **23 / 25 / 26 ms** | 0 | 19 / 20 / 20 ms | 7 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | 6 | **1,873 / 1,901 / 2,046 ms** | 4 *(500 ms repl TO)* | 19 / 19 / 20 ms | 7 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | *Unaffected* | 6 | 6 / 7 / 12 ms | 0 | 18 / 19 / 19 ms | 7 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart *(3 trials: tx2, tx3, tx1)* | **Primary** | 6 | **22 / 26 / 31 ms** | 0 | 19 / 20 / 37 ms | 7 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | 12 | **5 / 9 / 11 ms** *(0 ms failover)* | 0 | 18 / 19 / 23 ms | 9 ms | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) *(2 trials)* | **Primary** | 4 | **25 / 28 / 30 ms** | 0 | 22 / 26 / 29 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | **Secondary** | 4 | **257 / 266 / 271 ms** | 0–1 | 19 / 20 / 20 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | *Unaffected* | 4 | 6 / 9 / 12 ms | 0 | 19 / 19 / 19 ms | — | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) *(2 trials)* | **Primary** | 4 | **26 / 26 / 28 ms** | 0 | 24 / 26 / 30 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | **Secondary** | 8 | **6 / 7 / 8 ms** *(0 ms failover)* | 0 | 19 / 20 / 21 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart *(2 trials)* | **Primary** | 4 | **25 / 26 / 29 ms** | 0 | 19 / 20 / 21 ms | 6 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | 4 | **243 / 248 / 252 ms** | 1 | 19 / 20 / 21 ms | 6 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | *Unaffected* | 4 | 6 / 6 / 7 ms | 0 | 18 / 20 / 20 ms | 6 ms | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart *(2 trials)* | **Primary** | 4 | **22 / 24 / 27 ms** | 0 | 20 / 24 / 25 ms | 13 ms | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | 8 | **7 / 12 / 13 ms** *(0 ms failover)* | 0 | 20 / 20 / 25 ms | 9 ms | 0 / 0 | **PASS** |

#### Idle-Stream Proactive Failover (No Active Client)

| ID | RF | Fault | Victim Role | Samples | Proactive SM Failover (min / med / max) | Post-Failover Write Latency | Result |
|---|---:|---|---|---:|---|---:|---|
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | **Primary** | 4 | **1,283 / 1,335 / 1,387 ms** | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | **Secondary** | 4 | **1,282 / 1,335 / 1,388 ms** | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | *Unaffected* | 4 | **0 ms** *(no failover)* | 1–2 ms | **PASS** |
| **A8** | 3 | `SIGKILL` *(tx1, tx2)* | **Primary** | 4 | **1,241 / 1,329 / 1,395 ms** | 1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` *(tx1, tx2)* | **Secondary** | 8 | **0 ms** *(quorum 2/3 intact)* | 1 ms | **PASS** |

---

### 3.2 Profile B — Default Helm / Code Config (`heartbeat_interval = 5000 ms`, `heartbeat_check = 3000 ms`, `replication_timeout = 500 ms`)

#### Active Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **24 / 27 / 29 ms** | 0 | 20 / 20 / 20 ms | 9 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 4 | **5,852 / 5,854 / 5,855 ms** | 10 *(500 ms repl TO)* | 19 / 20 / 23 ms | 6 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | *Unaffected* | 4 | 6 / 7 / 8 ms | 0 | 19 / 20 / 21 ms | 8 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **23 / 32 / 38 ms** | 0 | 19 / 25 / 29 ms | 11 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 8 | **7 / 22 / 38 ms** *(0 ms failover)* | 0 | 19 / 20 / 50 ms | 11 ms | 0 / 0 | **PASS** |

#### Idle-Stream Proactive Failover (No Active Client)

| ID | RF | Fault | Victim Role | Samples | Proactive SM Failover (min / med / max) | Post-Failover Write Latency | Result |
|---|---:|---|---|---:|---|---:|---|
| **B3** | 2 | `SIGKILL` *(tx1)* | **Primary** | 2 | **7,397 / 7,398 / 7,399 ms** | 1 ms | **PASS** |
| **B3** | 2 | `SIGKILL` *(tx1)* | **Secondary** | 2 | **7,398 / 7,399 / 7,400 ms** | 1 ms | **PASS** |
| **B3** | 2 | `SIGKILL` *(tx1)* | *Unaffected* | 2 | **0 ms** | 1 ms | **PASS** |
| **B4** | 3 | `SIGKILL` *(tx1)* | **Primary** | 2 | **7,372 / 7,384 / 7,395 ms** | 1 ms | **PASS** |
| **B4** | 3 | `SIGKILL` *(tx1)* | **Secondary** | 4 | **0 ms** *(quorum 2/3 intact)* | 1 ms | **PASS** |

---

## 4. Millisecond Anatomy of Failover Paths

Inspecting `A1_RF2_SIGKILL-t1` StreamManager logs reveals the exact phase-by-phase breakdown:

### 4.1 Primary Crash (`RF = 2` and `RF = 3`, Measured: `22–38 ms`)
1. **`+0.4 ms` — Client fail-fast detection:** `StreamClient` detects TCP EOF/RST, atomically marks the socket closed, and `ClusterClient::append` immediately evicts the dead socket and sends `Seal(stream_id, epoch)` to StreamManager.
2. **`+2.5 ms` — SM Phase 1 Primary probe:** `EnClientPool::get` evicts the closed pooled socket to the dead Primary and dials fresh, receiving an immediate `Connection refused` (or `UnknownStream` on a fast in-place restart) without waiting for the `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT`. SM records `primary_lost_state = true` and adds the dead Primary to `SealResolution::failed_addrs`.
3. **`+2.8 ms` — Secondary quorum seal (`0.3 ms`):** SM seals surviving Secondaries in parallel (`1/1` for `RF=2`, `2/2` for `RF=3`) and derives the authoritative committed offset.
4. **`+16.0 ms` — Atomic MySQL epoch bump + Eager `RegisterExtent` (`~13 ms`):** SM commits `bump_epoch_and_seal_allocate` (excluding `failed_addrs`), dispatches Phase 2 `SealExtentNodeCommit` + immediate DR `FlushExtent`, and receives parallel `RegisterExtent` ACKs from the new Primary and Secondary in `< 1 ms` before flipping `primary_ready = 1`.
5. **`+23–26 ms` — Client resume + DR S3 Flush complete:** `ClusterClient::append` connects to the new Primary and commits the retried append with **`0` caller-visible errors**; concurrently, surviving Secondary `en-tx3` finishes uploading the sealed extent to Silo S3 and transitions MySQL `Sealed -> Flushed` at **`+25.2 ms`**.

### 4.2 Secondary Outage: `RF = 3` vs `RF = 2`
- **`RF = 3` (Zero-Pause Continuity):** Write quorum requires `Primary + 1 of 2 Secondaries`. When 1 Secondary dies or restarts, the surviving Secondary continues returning watermarks uninterrupted. `heartbeat_checker` evaluates `primary_alive && alive_count (2) >= quorum (2)` and performs **no epoch bump**. Measured max write gap is `5–38 ms` (baseline jitter; `0` write errors, `0` epoch bumps).
- **`RF = 2` (Heartbeat / Incarnation / Disconnect-Bounded):** Write quorum requires `Primary + 1 Secondary (2/2)`. When the Secondary stops, the Primary expires pending ACKs after `replication_timeout_ms` (`500 ms`) with `ErrorCode::Internal` (intentionally *not* triggering client `sm.seal()` storms while SM still considers the Secondary alive):
  - **Sustained `SIGKILL`:** Failover occurs as soon as SM expires the dead node (`last_heartbeat < NOW(3) - 1.5 * heartbeat_interval_ms`), which takes **`[0.5 * hb, 1.5 * hb + check]`** depending on phase alignment with the last heartbeat and check tick (`1.87–2.05 s` under `1s/1s`; `5.85–5.86 s` under `5s/3s`). Once marked `Dead`, SM seals the live Primary on the fast path (`~2 ms`) and allocates the surviving 3rd node in `~12 ms`.
  - **Fast in-place restart (`< 100 ms`):** The restarted Secondary immediately registers a new `incarnation_id` via `Connect`. On the very next `heartbeat_checker` tick (`<= heartbeat_check_interval_ms`), `get_replicas_with_liveness` flags `node_incarnation != current_incarnation`, failing over in **`257–271 ms`** without waiting for heartbeat expiry.
  - **Graceful `SIGTERM`:** `ExtentNode::stop()` immediately sends `Disconnect` to SM (`mark_node_dead`), bypassing `1.5 * heartbeat_interval_ms` so SM fails over on the next tick in **`243–252 ms`**.

### 4.3 Node Restart & Rejoin (`0 ms` Disruption)
Across all sustained-outage trials (`A1`, `A2`, `A5`, `A6`, `B1`, `B2`), restarting the previously killed ExtentNode produced **`0` write errors**, **`0` read errors**, and **`0` spurious epoch bumps**, with write gaps (`5–13 ms`) indistinguishable from normal pacing. The rejoined node registers a fresh `incarnation_id`, `EnClientPool` evicts stale sockets, and the node becomes eligible for future allocations and rebalancing.

---

## 5. Production Issue Caught & Fixed During SLA Testing

### Stale-Socket EOF Race in `StreamClient` & Connection Pools (Fixed)

**Initial measurement anomaly:** Before the fix, Primary outages exhibited a bimodal distribution — **`123–132 ms`** in most `SIGKILL` trials, spiking to **`2,005–2,126 ms`** during `SIGTERM`, fast restart, and occasional `SIGKILL` runs.

**Root cause in `components/client/src/lib.rs` and `components/stream-manager/src/store.rs`:**
1. When a remote node closed its TCP socket while no request was in flight, `StreamClient::reader_task` observed EOF, drained the empty `pending` map, and exited — leaving `writer_task` running and leaving pooled clients marked usable.
2. The next `send_request()` inserted its waiter into `inner.pending` and forwarded the frame to `write_tx`. `writer_task` hit `Broken pipe (os error 32)` and broke *without* draining `inner.pending`, stalling the caller for the entire `request_timeout` (`2,000 ms` in `ClusterClient`, or `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT` in SM's `EnClientPool`, which also suppressed immediate `primary_lost_state = true` DR flush).

**Fix applied & unit-tested:**
- Guarded `pending` and `closed` under the same `SyncMutex<PendingState>` inside `StreamClient::Inner` with `close_and_fail_pending()` + `Notify` so `reader_task` EOF wakes and stops `writer_task`, `writer_task` errors drain all pending waiters, and `send_request()` rejects closed clients immediately.
- Added `StreamClient::is_closed()` and evicted closed connections eagerly in `ClusterClient::get_sm_client`, `ClusterClient::get_extent_node_client`, and StreamManager's `EnClientPool::get` / `send_request`.
- Added regression tests `send_request_fails_fast_after_peer_eof_without_waiting_for_timeout` and `send_request_fails_fast_when_peer_drops_concurrently` in `components/client/src/lib.rs`.

**Before vs. After Verification (36 Primary Failover Samples Across All 8 Primary Scenarios):**

| Scenario | Before Fix (min / med / max) | After Fix (min / med / max) | Improvement |
|---|---:|---:|---:|
| **A1** `RF=2` Primary `SIGKILL` (`n=6`) | 124 / 126 / 128 ms | **23 / 25 / 26 ms** | **5.0× faster** |
| **A2** `RF=3` Primary `SIGKILL` (`n=6`) | 123 / 126 / 130 ms | **22 / 26 / 31 ms** | **4.8× faster** |
| **A3** `RF=2` Primary Fast Restart (`n=4`) | 125 / 127 / 2,007 ms | **25 / 28 / 30 ms** | **67× faster max** |
| **A4** `RF=3` Primary Fast Restart (`n=4`) | 126 / 128 / 132 ms | **26 / 26 / 28 ms** | **4.9× faster** |
| **A5** `RF=2` Primary `SIGTERM` (`n=4`) | 2,005 / 2,006 / 2,006 ms | **25 / 26 / 29 ms** | **77× faster med** |
| **A6** `RF=3` Primary `SIGTERM` (`n=4`) | 126 / 1,068 / 2,006 ms | **22 / 24 / 27 ms** | **45× faster med / 74× max** |
| **B1** `RF=2` Default Primary `SIGKILL` (`n=4`) | 123 / 125 / 127 ms | **24 / 27 / 29 ms** | **4.6× faster** |
| **B2** `RF=3` Default Primary `SIGKILL` (`n=4`) | 125 / 1,125 / 2,126 ms | **23 / 32 / 38 ms** | **35× faster med / 56× max** |

---

## 6. Operational Checklist for Meeting SLA Targets

1. **Choose `RF = 3` for zero-pause Secondary outage tolerance** (and place `>= 3` ExtentNodes across distinct AZs/racks via `availability_zone` / `placement_group`).
2. **Tune heartbeat timers to match your `RF = 2` Secondary RTO budget:**
   - Strict (`<= 3 s` RTO): `heartbeat_interval_ms = 1000`, `heartbeat_check_interval_ms = 1000`.
   - Balanced (`<= 11 s` RTO, Helm default): `heartbeat_interval_ms = 5000`, `heartbeat_check_interval_ms = 3000`.
3. **Prefer graceful `SIGTERM` for planned maintenance / rolling upgrades:** Triggers immediate `Disconnect` and S3 drain (`shutdown_flush_timeout_secs`), cutting `RF = 2` Secondary failover from `~1.9 s` (`SIGKILL`) to **`~248 ms`** and keeping Primary failover at **`22–29 ms`**.
4. **Gate rolling restarts on `/readyz` (`/cluster/drain-safe`):** Ensures no S3 extent is left with a single in-memory copy before terminating the next ExtentNode (`CARBON-009`).
5. **Size `flush_interval_secs` to your catastrophic-outage RPO budget:** Default `60 s` bounds maximum unflushed RAM data on simultaneous majority node loss; lower to `15–30 s` if stricter disaster RPO is required (trading off slightly higher S3 PUT rate on low-traffic streams).

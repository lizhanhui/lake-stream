# SLA Failover Measurement History

This archive preserves earlier SLA failover benchmark runs and historical root-cause investigations superseded by newer measurements. For the **latest RTO/RPO goals and verification results**, see [docs/sla.md](sla.md).

---

## `v0.14.0` Baseline (`830a524`, Superseded by `b2da499`)

Executed on `tx.dev` (`9.134.132.135`), `tx2.dev` (`9.134.135.80`), and `tx3.dev` (`21.6.29.178`) on `lake-stream v0.13.0 → v0.14.0` (S3 v2 format, prior to `CARBON-015`, 12-byte `LogAppendTime` timestamps, and RocksDB-style v4 SST).

### Aggregate Integrity (`24 / 24 PASS`)
- **Verified ACKed records:** `426,126 / 426,126` (`+ 77` committed un-ACKed in-flight records)
- **Live concurrent tail-read records verified:** `1,383,408`
- **Missing ACKed records (RPO):** `0`
- **Corrupted or duplicate records:** `0`
- **Extent metadata offset gaps:** `0`
- **Sealed extents durably flushed to Silo S3:** `92 / 92` (`100%`)
- **Healthy baseline write latency:** `p50 = 0.33–0.44 ms`, `p99 = 0.56–1.34 ms`

### Profile A — Fast-Failover Config (`heartbeat_interval = 1000 ms`, `heartbeat_check = 1000 ms`, `replication_timeout = 500 ms`)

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

#### Idle-Stream Proactive Failover

| ID | RF | Fault | Victim Role | Samples | Proactive SM Failover (min / med / max) | Post-Failover Write Latency | Result |
|---|---:|---|---|---:|---|---:|---|
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | **Primary** | 4 | **1,283 / 1,335 / 1,387 ms** | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | **Secondary** | 4 | **1,282 / 1,335 / 1,388 ms** | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | *Unaffected* | 4 | **0 ms** *(no failover)* | 1–2 ms | **PASS** |
| **A8** | 3 | `SIGKILL` *(tx1, tx2)* | **Primary** | 4 | **1,241 / 1,329 / 1,395 ms** | 1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` *(tx1, tx2)* | **Secondary** | 8 | **0 ms** *(quorum 2/3 intact)* | 1 ms | **PASS** |

### Profile B — Default Helm / Code Config (`heartbeat_interval = 5000 ms`, `heartbeat_check = 3000 ms`, `replication_timeout = 500 ms`)

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **24 / 27 / 29 ms** | 0 | 20 / 20 / 20 ms | 9 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 4 | **5,852 / 5,854 / 5,855 ms** | 10 *(500 ms repl TO)* | 19 / 20 / 23 ms | 6 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | *Unaffected* | 4 | 6 / 7 / 8 ms | 0 | 19 / 20 / 21 ms | 8 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **23 / 32 / 38 ms** | 0 | 19 / 25 / 29 ms | 11 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 8 | **7 / 22 / 38 ms** *(0 ms failover)* | 0 | 19 / 20 / 50 ms | 11 ms | 0 / 0 | **PASS** |
| **B3** | 2 | Idle `SIGKILL` *(tx1)* | **Primary / Secondary** | 2 / 2 | **7,397–7,399 ms** / **7,398–7,400 ms** | — | — | — | post-write 1 ms | **PASS** |
| **B4** | 3 | Idle `SIGKILL` *(tx1)* | **Primary / Secondary** | 2 / 4 | **7,372–7,395 ms** / **0 ms** | — | — | — | post-write 1 ms | **PASS** |

---

## Pre-Fix Discovery (`2696077` → `830a524`): Stale-Socket EOF Race in `StreamClient` & Connection Pools

Before `830a524`, Primary outages exhibited a bimodal distribution (`123–132 ms` typical, spiking to `2,005–2,126 ms` on `SIGTERM`, fast restart, and occasional `SIGKILL`) because `StreamClient::reader_task` exited on peer EOF without stopping `writer_task`, and `writer_task` exited on `Broken pipe` without draining `inner.pending`, stalling callers for `request_timeout` (`2,000 ms` in `ClusterClient` / `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT` in SM `EnClientPool`).

Guarding `PendingMap` + `closed` under `SyncMutex<PendingState>` with `close_and_fail_pending()` + `Notify` and eagerly evicting closed pooled sockets in `ClusterClient` and `EnClientPool` produced the following improvement (36 Primary failover samples across all 8 Primary scenarios):

| Scenario | Before Fix (`2696077`, min / med / max) | After Fix (`830a524`, min / med / max) | Improvement |
|---|---:|---:|---:|
| **A1** `RF=2` Primary `SIGKILL` (`n=6`) | 124 / 126 / 128 ms | **23 / 25 / 26 ms** | **5.0× faster** |
| **A2** `RF=3` Primary `SIGKILL` (`n=6`) | 123 / 126 / 130 ms | **22 / 26 / 31 ms** | **4.8× faster** |
| **A3** `RF=2` Primary Fast Restart (`n=4`) | 125 / 127 / 2,007 ms | **25 / 28 / 30 ms** | **67× faster max** |
| **A4** `RF=3` Primary Fast Restart (`n=4`) | 126 / 128 / 132 ms | **26 / 26 / 28 ms** | **4.9× faster** |
| **A5** `RF=2` Primary `SIGTERM` (`n=4`) | 2,005 / 2,006 / 2,006 ms | **25 / 26 / 29 ms** | **77× faster med** |
| **A6** `RF=3` Primary `SIGTERM` (`n=4`) | 126 / 1,068 / 2,006 ms | **22 / 24 / 27 ms** | **45× faster med / 74× max** |
| **B1** `RF=2` Default Primary `SIGKILL` (`n=4`) | 123 / 125 / 127 ms | **24 / 27 / 29 ms** | **4.6× faster** |
| **B2** `RF=3` Default Primary `SIGKILL` (`n=4`) | 125 / 1,125 / 2,126 ms | **23 / 32 / 38 ms** | **35× faster med / 56× max** |

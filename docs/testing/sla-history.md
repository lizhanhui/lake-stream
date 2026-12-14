# SLA Failover Measurement History

This archive preserves earlier SLA failover benchmark runs and historical root-cause investigations superseded by newer measurements. For the **latest RTO/RPO goals and verification results**, see [docs/testing/sla.md](sla.md).

---

## `v0.17.0` Baseline (`9a01e1b`, **10 / 10 PASS**, Superseded by `v0.23.0` / `f8b636d`)

Executed on `tx.dev` (`9.134.132.135`), `tx2.dev` (`9.134.135.80`), and `tx3.dev` (`21.6.29.178`) at `v0.17.0` (`feat/record-batch`: `9a01e1b` / `f31a094`, universal 16-byte variable-stride `RecordBatch` framing, per-stream `TimestampType`, interleaved 4 KiB `SparseExtentIndex`, RocksDB-style v4 SST S3 extents, graceful `IsolateNode`, degraded-RF auto-re-expansion, and proactive Primary `HealReplica` `0x1D`).

### Aggregate Integrity (`10 / 10 PASS`, victim `en-tx2`)
- **Verified ACKed records:** `180,939 / 180,939` (`+ 6` committed un-ACKed in-flight records)
- **Missing ACKed records (RPO):** `0`
- **Corrupted or duplicate records:** `0`
- **Extent metadata offset gaps:** `0`
- **Sealed extents durably flushed to Silo S3 (v4 SST):** `62 / 62` (`100%`)
- **Client write errors across all active scenarios:** `0`
- **Healthy baseline write latency:** `p50 = 0.28–0.53 ms`, `p99 = 0.38–0.73 ms`

### Profile A — Fast-Failover Config (`heartbeat_interval = 1000 ms`, `heartbeat_check = 1000 ms`, `replication_timeout = 500 ms`)

#### Active Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Write RTO (min–max) | Client Write Errors | Read RTO (min–max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---|---:|---|---:|---:|---|
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Primary** | **27–30 ms** | 0 | 20 ms | 10 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | **29–31 ms** *(Primary `HealReplica`)* | **0** | 20–21 ms | 10 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | *Unaffected* | 5 ms | 0 | 19 ms | 10 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Primary** | **24 ms** | 0 | 20 ms | 31 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | **4–5 ms** *(0 ms failover)* | 0 | 19–20 ms | 37 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Primary** | **24–26 ms** | 0 | 19 ms | 5 ms | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Secondary** | **27–34 ms** | **0** | 19–20 ms | 5 ms | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | *Unaffected* | 4 ms | 0 | 18 ms | 5 ms | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Primary** | **28–29 ms** | 0 | 20 ms | 35 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Secondary** | **4–5 ms** *(0 ms failover)* | 0 | 18 ms | 40 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Primary / Secondary / Unaffected** | **`0` write errors** *(self-isolation)* | **0** | `<= 21 ms` | `<= 10 ms` | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Primary** | **21–27 ms** | 0 | 19–20 ms | 35 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | **5 ms** *(0 ms failover)* | 0 | 19 ms | 41 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |

#### Idle-Stream Proactive Failover

| ID | RF | Fault | Victim Role | Proactive Failover | Post-Failover Write Latency | Result |
|---|---:|---|---|---|---:|---|
| **A7** | 2 | `SIGKILL` | **Primary** | **1,923 ms** | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` | **Secondary** | **225–226 ms** *(Primary `HealReplica`)* | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` | *Unaffected* | **0 ms** *(no failover)* | 0–1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` | **Primary** | **1,901 ms** | 1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` | **Secondary** | **0 ms** *(quorum 2/3 intact)* | 1 ms | **PASS** |

### Profile B — Default Helm / Code Config (`heartbeat_interval = 5000 ms`, `heartbeat_check = 3000 ms`, `replication_timeout = 500 ms`)

| ID | RF | Outage & Restart Mode | Victim Role | Write RTO (min–max) | Client Write Errors | Read RTO (min–max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---|---:|---|---:|---:|---|
| **B1** | 2 | `SIGKILL` (10 s outage) -> Restart | **Primary** | **28 ms** | 0 | 20 ms | 5 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (10 s outage) -> Restart | **Secondary** | **31–33 ms** *(Primary `HealReplica`)* | **0** | 19–20 ms | 5 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (10 s outage) -> Restart | *Unaffected* | 4 ms | 0 | 19 ms | 5 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (10 s outage) -> Restart | **Primary** | **23–25 ms** | 0 | 19–20 ms | 30 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **B2** | 3 | `SIGKILL` (10 s outage) -> Restart | **Secondary** | **4 ms** *(0 ms failover)* | 0 | 18–19 ms | 35 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |

---

## `v0.15.0+` Baseline (`b4480d8`, Superseded by `v0.17.0` / `f31a094`)

Executed on `tx.dev` (`9.134.132.135`), `tx2.dev` (`9.134.135.80`), and `tx3.dev` (`21.6.29.178`) at `b4480d8` (`lake-stream v0.15.0+`, 12-byte `LogAppendTime` record headers, RocksDB-style v4 SST S3 extents, graceful `IsolateNode`, degraded-RF auto-re-expansion, proactive Primary self-healing `HealReplica` `0x1D` for `RF >= 2`, fixed-rate `heartbeat_checker` + parallel Phase 2 repair, `Connect` incarnation wake-up, and zero-sleep route-advance retries).

### Aggregate Integrity (`24 / 24 PASS`)
- **Verified ACKed records:** `461,702 / 461,702` (`+ 15` committed un-ACKed in-flight records)
- **Live concurrent tail-read records verified:** `1,453,312` (`0` corrupt)
- **Missing ACKed records (RPO):** `0`
- **Corrupted or duplicate records:** `0`
- **Extent metadata offset gaps:** `0`
- **Sealed extents durably flushed to Silo S3 (v4 SST):** `152 / 152` (`100%`)
- **Healthy baseline write latency:** `p50 = 0.26–0.50 ms`, `p99 = 0.36–1.67 ms`

### Profile A — Fast-Failover Config (`heartbeat_interval = 1000 ms`, `heartbeat_check = 1000 ms`, `replication_timeout = 500 ms`)

#### Active Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart *(3 trials: tx2, tx3, tx1)* | **Primary** | 6 | **26 / 27 / 30 ms** | 0 | 19 / 20 / 22 ms | 5 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | 6 | **31 / 34 / 36 ms** *(Primary `HealReplica`)* | **0** | 19 / 20 / 20 ms | 8 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | *Unaffected* | 6 | 5 / 5 / 7 ms | 0 | 18 / 19 / 19 ms | 8 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart *(3 trials: tx2, tx3, tx1)* | **Primary** | 6 | **23 / 24 / 27 ms** | 0 | 19 / 20 / 20 ms | 34 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | 12 | **4 / 6 / 6 ms** *(0 ms failover)* | 0 | 19 / 19 / 19 ms | 40 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) *(2 trials)* | **Primary** | 3 | **27 / 29 / 33 ms** | 0 | 28 / 29 / 29 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | **Secondary** | 5 | **29 / 36 / 38 ms** | **0** | 19 / 20 / 21 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | *Unaffected* | 4 | 5 / 5 / 5 ms | 0 | 19 / 19 / 21 ms | — | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) *(2 trials)* | **Primary** | 3 | **24 / 30 / 38 ms** *(1 failover + 1 re-expand)* | 0 | 29 / 29 / 29 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | **Secondary** | 9 | **17 / 27 / 46 ms** *(rejoin re-expand)* | 0 | 19 / 20 / 20 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart *(2 trials)* | **Primary** | 2 | **20 / 20 / 21 ms** | 0 | 19 / 19 / 19 ms | 5 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | 7 | **24 / 28 / 39 ms** *(self-isolation)* | **0** | 19 / 20 / 21 ms | 5 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | *Unaffected* | 3 | 5 / 6 / 6 ms | 0 | 19 / 19 / 19 ms | 5 ms | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart *(2 trials)* | **Primary** | 2 | **18 / 18 / 18 ms** | 0 | 19 / 20 / 20 ms | 33 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | 10 | **4 / 4 / 5 ms** *(0 ms failover)* | 0 | 19 / 19 / 20 ms | 37 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |

#### Idle-Stream Proactive Failover

| ID | RF | Fault | Victim Role | Samples | Proactive Failover (min / med / max) | Post-Failover Write Latency | Result |
|---|---:|---|---|---:|---|---:|---|
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | **Primary / Secondary / Unaffected** | 4 / 5 / 3 | **1,200–1,225 ms** / **60–237 ms** *(Primary `HealReplica`)* / **0 ms** | 1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` *(tx1, tx2)* | **Primary / Secondary** | 4 / 8 | **1,209–1,237 ms** / **0 ms** *(quorum 2/3 intact)* | 1 ms | **PASS** |

### Profile B — Default Helm / Code Config (`heartbeat_interval = 5000 ms`, `heartbeat_check = 3000 ms`, `replication_timeout = 500 ms`)

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **26 / 27 / 29 ms** | 0 | 19 / 20 / 20 ms | 7 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 4 | **29 / 30 / 36 ms** *(Primary `HealReplica`)* | **0** | 19 / 20 / 21 ms | 7 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | *Unaffected* | 4 | 5 / 6 / 7 ms | 0 | 19 / 19 / 20 ms | 7 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **24 / 27 / 28 ms** | 0 | 19 / 20 / 20 ms | 32 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 8 | **4 / 4 / 6 ms** *(0 ms failover)* | 0 | 19 / 20 / 20 ms | 39 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **B3** | 2 | Idle `SIGKILL` *(tx1)* | **Primary / Secondary / Unaffected** | 2 / 2 / 2 | **6,222–6,223 ms** / **55–57 ms** *(Primary `HealReplica`)* / **0 ms** | — | — | — | post-write 1 ms | **PASS** |
| **B4** | 3 | Idle `SIGKILL` *(tx1)* | **Primary / Secondary** | 2 / 4 | **6,217–6,218 ms** / **0 ms** | — | — | — | post-write 1 ms | **PASS** |

---

## `v0.15.0` Baseline (`b2da499`, Superseded by `b4480d8`)

Executed on `tx.dev` (`9.134.132.135`), `tx2.dev` (`9.134.135.80`), and `tx3.dev` (`21.6.29.178`) at `b2da499` (`lake-stream v0.14.0+`, including `CARBON-015`, 12-byte `LogAppendTime` record timestamps, and RocksDB-style v4 SST S3 extents; prior to Primary-driven `RF = 2` `HealReplica`, fixed-rate `heartbeat_checker` + parallel Phase 2 repair, `Connect` incarnation wake-up, and zero-sleep route-advance retries).

### Aggregate Integrity (`24 / 24 PASS`)
- **Verified ACKed records:** `424,178 / 424,178` (`+ 76` committed un-ACKed in-flight records)
- **Live concurrent tail-read records verified:** `1,366,592`
- **Missing ACKed records (RPO):** `0`
- **Corrupted or duplicate records:** `0`
- **Extent metadata offset gaps:** `0`
- **Sealed extents durably flushed to Silo S3 (v4 SST):** `95 / 95` (`100%`)
- **Healthy baseline write latency:** `p50 = 0.34–0.45 ms`, `p99 = 0.52–2.29 ms`

### Profile A — Fast-Failover Config (`heartbeat_interval = 1000 ms`, `heartbeat_check = 1000 ms`, `replication_timeout = 500 ms`)

#### Active Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart *(3 trials: tx2, tx3, tx1)* | **Primary** | 5 | **21 / 25 / 28 ms** | 0 | 19 / 20 / 20 ms | 9 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | 8 | **972 / 1,445 / 2,064 ms** | 2–4 *(500 ms repl TO)* | 20 / 20 / 25 ms | 7 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | *Unaffected* | 5 | 6 / 8 / 11 ms | 0 | 19 / 20 / 25 ms | 7 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart *(3 trials: tx2, tx3, tx1)* | **Primary** | 6 | **23 / 24 / 26 ms** | 0 | 20 / 20 / 21 ms | 8 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | 12 | **6 / 7 / 18 ms** *(0 ms failover)* | 0 | 19 / 19 / 29 ms | 8 ms | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) *(2 trials)* | **Primary** | 4 | **25 / 28 / 29 ms** | 0 | 26 / 30 / 31 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | **Secondary** | 4 | **276 / 280 / 283 ms** | 0–1 | 19 / 20 / 20 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | *Unaffected* | 4 | 5 / 6 / 6 ms | 0 | 19 / 19 / 20 ms | — | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) *(2 trials)* | **Primary** | 4 | **23 / 24 / 26 ms** | 0 | 22 / 30 / 31 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 100 ms`) | **Secondary** | 8 | **6 / 10 / 10 ms** *(0 ms failover)* | 0 | 19 / 20 / 21 ms | — *(inline)* | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart *(2 trials)* | **Primary** | 4 | **24 / 24 / 30 ms** | 0 | 19 / 19 / 20 ms | 8 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | 4 | **258 / 264 / 267 ms** | 1 | 19 / 20 / 20 ms | 9 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | *Unaffected* | 4 | 6 / 7 / 8 ms | 0 | 19 / 19 / 20 ms | 8 ms | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart *(2 trials)* | **Primary** | 4 | **25 / 26 / 28 ms** | 0 | 19 / 20 / 21 ms | 8 ms | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | 8 | **6 / 9 / 18 ms** *(0 ms failover)* | 0 | 19 / 19 / 21 ms | 11 ms | 0 / 0 | **PASS** |

#### Idle-Stream Proactive Failover

| ID | RF | Fault | Victim Role | Samples | Proactive SM Failover (min / med / max) | Post-Failover Write Latency | Result |
|---|---:|---|---|---:|---|---:|---|
| **A7** | 2 | `SIGKILL` *(tx1, tx2)* | **Primary / Secondary / Unaffected** | 4 / 4 / 4 | **1,290–1,403 ms** / **1,289–1,404 ms** / **0 ms** | 1–2 ms | **PASS** |
| **A8** | 3 | `SIGKILL` *(tx1, tx2)* | **Primary / Secondary** | 4 / 8 | **1,289–1,381 ms** / **0 ms** *(quorum 2/3 intact)* | 1 ms | **PASS** |

### Profile B — Default Helm / Code Config (`heartbeat_interval = 5000 ms`, `heartbeat_check = 3000 ms`, `replication_timeout = 500 ms`)

| ID | RF | Outage & Restart Mode | Victim Role | Samples | Write RTO (min / med / max) | Client Write Errors | Read RTO (min / med / max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---:|---|---:|---|---:|---:|---|
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **25 / 26 / 28 ms** | 0 | 20 / 20 / 22 ms | 8 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 4 | **5,850 / 5,871 / 5,890 ms** | 10 *(500 ms repl TO)* | 21 / 22 / 26 ms | 8 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | *Unaffected* | 4 | 7 / 8 / 9 ms | 0 | 20 / 21 / 23 ms | 8 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart *(2 trials: tx2, tx3)* | **Primary** | 4 | **24 / 25 / 27 ms** | 0 | 19 / 20 / 21 ms | 9 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | 8 | **10 / 10 / 16 ms** *(0 ms failover)* | 0 | 19 / 20 / 22 ms | 9 ms | 0 / 0 | **PASS** |
| **B3** | 2 | Idle `SIGKILL` *(tx1)* | **Primary / Secondary / Unaffected** | 2 / 2 / 2 | **7,408–7,409 ms** / **7,409–7,410 ms** / **0 ms** | — | — | — | post-write 1–2 ms | **PASS** |
| **B4** | 3 | Idle `SIGKILL` *(tx1)* | **Primary / Secondary** | 2 / 4 | **7,396 ms** / **0 ms** | — | — | — | post-write 1 ms | **PASS** |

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

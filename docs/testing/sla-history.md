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

---

## Archived before the 2026-12-19 UTC qualification

Snapshot of [sla.md](sla.md) at `375b3ff`, retained verbatim below. Its dates, environment, measurements and references to the latest version are historical.

# Lake Stream Service Level Agreement (SLA): Failover, RTO & RPO

This document defines the **Recovery Time Objective (RTO)** and **Recovery Point Objective (RPO)** targets for **Lake Stream**, and records the **latest empirical single-node ExtentNode outage and restart failover benchmarks** executed across a live 3-host Linux cluster (`tx.dev`, `tx2.dev`, `tx3.dev`) for both **`RF = 2`** and **`RF = 3`** on **`v0.23.0` (`develop @ f8b636d`)** — featuring the lock-free single-writer stream pipeline (`StreamWriterCell` + `ArcSwap<StreamView>`), persisted `epoch_transition` state machine, universal 16-byte variable-stride `RecordBatch` framing, per-stream `TimestampType` (`LogAppendTime` / `CreateTime`), interleaved 4 KiB `SparseExtentIndex`, RocksDB-style v4 SST S3 extents (on a dedicated `s3-io` runtime), per-core `quanta`-timed metrics, graceful `IsolateNode`, degraded-RF auto-re-expansion, and proactive Primary `HealReplica` (`0x1D`).

Section 3.4 is the current re-run: the same 12-case matrix on **`v0.24.0` (`develop @ ea0381f`)** for both metadata backends (MySQL and embedded OpenRaft + RocksDB), including a 3-node Raft leader election.

For earlier baselines (`v0.17.0` / `9a01e1b`, `b4480d8`, `b2da499`, `v0.14.0` / `830a524`) and the `StreamClient` stale-socket fix progression, see [docs/testing/sla-history.md](sla-history.md). The `v0.23.0` tables in section 3 stay in place as the previous single-backend baseline.

Section 6 defines the `JournalS3` RPO suite `J1`–`J3` and records the **`2026-12-17` run on `tx.dev` / `tx2.dev` / `tx3.dev`** (`test/journal-s3-rpo @ 8e4fbdb`): **6 / 6 PASS**, `0 / 2,304` pre-kill acknowledged records lost ([docs/plan/journal-s3-rpo.md](../plan/journal-s3-rpo.md)).

---

## 1. RTO & RPO Goals

### 1.1 Recovery Point Objective (RPO)

| Failure Scope | Stream Configuration | RPO Goal | Mechanism & Verification |
|---|---|---|---|
| **Single ExtentNode crash / outage** (`SIGKILL`, `SIGTERM`, power loss, restart) | `RF >= 2`, `StorageClass::S3` or `Memory` | **0 records** (zero acknowledged data loss) | Broadcast quorum ACK (`Primary + RF/2 Secondaries`) before client ACK + intersecting secondary seal quorum (`RF=2: 1/1`, `RF=3: 2/2`) + immediate DR S3 flush. **Verified: `0 / 205,816` ACKed records lost in `v0.23.0` (`f8b636d`, 12/12 runs; `0 / 180,939` in `v0.17.0`; `0 / 461,702` across 24 tests in `b4480d8` history).** |
| **Single AZ / rack outage** | `RF >= 2` across `>= RF` distinct AZs/racks | **0 records** | Hierarchical fault-domain replica spreading (`Allocator::select_fault_domain_diverse`: AZ -> placement group -> host). |
| **Single StreamManager crash** | Multi-SM (`>= 2` instances) + HA MySQL | **0 records** | StreamManager is stateless (all metadata in MySQL); data plane writes continue autonomously during SM failover. |
| **Simultaneous majority / full-cluster RAM loss** (`>= RF/2 + 1` nodes lost concurrently) | `RF >= 2`, `StorageClass::S3` | **`<= flush_interval_secs`** (default **60 s**; tunable to **10–30 s**) | Active extents reside in replicated RAM without local WAL; time-based sealing (`flush_interval_secs`) and size-based rollovers (`min_extent_capacity`–`max_extent_capacity`) bound the unflushed S3 window. |
| **Single ExtentNode crash** | `RF = 1`, `StorageClass::S3` | **`<= flush_interval_secs`** (default **60 s**) | No secondary replica; unflushed active extent is lost on abrupt crash (graceful `SIGTERM` seals and drains to S3 within `shutdown_flush_timeout_secs`). Not recommended for zero-RPO workloads. |
| **Single ExtentNode crash / power loss** (`SIGKILL`) | `RF = 1`, `StorageClass::JournalS3` | **0 records** | Client ACK waits for Primary `RWF_DSYNC`. Restart replays the local ring. StreamManager accepts the recovered end offset on the `RF = 1` fast path, then flushes that extent to S3. **Verified: `0 / 768` pre-kill ACKed records lost in `J1` (MySQL + Raft, `8e4fbdb`).** |
| **Simultaneous data-plane power loss** (every ExtentNode `SIGKILL` before S3 flush; StreamManager metadata stays up) | `RF = 2`, `StorageClass::JournalS3` | **0 records** | Secondaries answer `UnknownStream`. StreamManager seals at the Primary `recovered_from_journal` end offset and flushes to S3. **Verified: `0 / 768` pre-kill ACKed records lost in `J2` (MySQL + Raft, `8e4fbdb`).** |
| **Simultaneous data-plane power loss** (every ExtentNode `SIGKILL` before S3 flush; StreamManager metadata stays up) | `RF = 3`, `StorageClass::JournalS3` | **0 records** | Same Primary-journal fallback as `RF = 2` once every Secondary reports `UnknownStream`. **Verified: `0 / 768` pre-kill ACKed records lost in `J3` (MySQL + Raft, `8e4fbdb`).** |

> **Fail-closed safety guarantee & disaster recovery:** If fewer than `fallback_seal_quorum(rf) = rf - (rf / 2 + 1) + 1` surviving secondaries respond during a Primary outage (e.g., 2 of 3 nodes down under `RF = 3`), StreamManager refuses to seal and advance the epoch rather than risking silent data loss. `StorageClass::JournalS3` full data-plane reboot is the path where every Secondary answers `UnknownStream` and the restarted Primary answers `recovered_from_journal`: StreamManager then seals at the journal end offset (`J2`, `J3`), while `RF = 1` accepts that Primary response directly (`J1`). For `StorageClass::Memory` and `StorageClass::S3`, if **every** replica of an epoch restarts and affirmatively answers `UnknownStream` (confirmed RAM wipe across the whole replica set, never a network partition), StreamManager automatically recovers the stream at its durable metadata floor (preserving already-`Flushed` S3 extents). When replicas are permanently unreachable (or a `JournalS3` Primary's local disk is permanently destroyed), operators can inspect impact with `lsctl repair stream <stream|--all> --dry-run` and restore write availability onto surviving ExtentNodes with `lsctl repair stream <stream|--all> --accept-data-loss`.

### 1.2 Recovery Time Objective (RTO) — Single ExtentNode Outage & Restart

RTO depends on two configuration profiles:
- **Fast-Failover Profile (Recommended for strict SLA):** `heartbeat_interval_ms = 1000`, `heartbeat_check_interval_ms = 1000`, `replication_timeout_ms = 500`.
- **Default Helm / Code Profile:** `heartbeat_interval_ms = 5000`, `heartbeat_check_interval_ms = 3000`, `replication_timeout_ms = 500`.

| Scenario | RF | Write RTO Goal (Fast Profile) | Write RTO Goal (Default Profile) | Read RTO Goal | Restart / Rejoin Disruption Goal | Governing Mechanism |
|---|---:|---|---|---|---|---|
| **Secondary crash (`SIGKILL`) or graceful stop (`SIGTERM`)** | **3** | **0 ms** *(zero failover pause)* | **0 ms** *(zero failover pause)* | **0 ms** | **<= 50 ms** *(auto-re-expansion to RF=3)* | Quorum (`2/3`: Primary + 1 Secondary) stays intact during outage (`0` epoch bumps, `0` write errors); on rejoin, `Connect` wakes `heartbeat_checker` to restore full `RF = 3` via `ReexpandDegraded` with `0` write errors. |
| **Primary crash (`SIGKILL`) or fast restart — active stream** | **2 / 3** | **<= 100 ms** *(measured 23–33 ms)* | **<= 100 ms** *(measured 24–29 ms)* | **<= 50 ms** | **0 ms** (`RF=2`) / **<= 50 ms** (`RF=3` re-expand) | Fail-fast TCP EOF/RST detection + client-driven `sm.seal()` -> immediate `Connection refused` / `UnknownStream` fallback -> secondary quorum seal -> MySQL bump + parallel `RegisterExtent` + 0 ms retry on route advance. *(Silent process freeze / blackhole without RST adds `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT`.)* |
| **Primary or Secondary graceful stop (`SIGTERM`) — active stream** | **2 / 3** | **<= 100 ms** *(measured 18–39 ms)* | **<= 100 ms** | **<= 50 ms** | **0 ms** (`RF=2`) / **<= 50 ms** (`RF=3` re-expand) | `ExtentNode::stop()` runs synchronous `IsolateNode(Panic)` before closing sockets — proactively evacuating `RF = 2` Primaries/Secondaries and `RF = 3` Primaries with `0` client write errors (`RF = 3` Secondaries skip evacuation when `N = 3`). |
| **Secondary crash (`SIGKILL`, sustained) — active stream** | **2** | **<= 100 ms** *(measured 31–36 ms)* | **<= 100 ms** *(measured 29–36 ms)* | **<= 50 ms** | **0 ms** | Primary `downstream` detects TCP EOF + `Connection refused` in `< 1 ms` and fires `UrgentHealEvent::PeerConnectFailed` -> `HealReplica` (`0x1D`) -> fast-path Primary seal + spare allocation (`0` client write errors). *(Silent process freeze / blackhole falls back to `QuorumTimeout` at `replication_timeout_ms = 500 ms` -> `~530 ms`.)* |
| **Secondary fast in-place restart (`< HB expiry`)** | **2** | **<= 100 ms** *(measured 29–38 ms)* | **<= 100 ms** | **<= 50 ms** | **0 ms** | Both `PeerConnectFailed` -> `HealReplica` and `handle_connect` incarnation-change wake-up on `heartbeat_checker` recover immediately (`0` client write errors). |
| **Idle stream proactive failover (no active writer)** | **2 / 3** *(Primary)* | **<= 2.5 s** *(measured 1.20–1.24 s)* | **<= 10.5 s** *(measured 6.22 s)* | **<= 50 ms** | **0 ms** | Fixed-rate SM leader `heartbeat_checker` marks expired node `Dead` and seals in parallel batches of 16 (`1.5 * hb + check + seal`). |
| **Idle stream proactive failover (no active writer)** | **2** *(Secondary)* | **<= 300 ms** *(measured 60–237 ms)* | **<= 300 ms** *(measured 55–57 ms)* | **<= 50 ms** | **0 ms** | Primary's persistent downstream TCP reader detects Secondary EOF + `Connection refused` even on idle streams and triggers `HealReplica` (`0x1D`). |
| **StreamManager leader crash (control plane)** | **2 / 3** | **0 ms** *(data plane unaffected)* | **0 ms** *(data plane unaffected)* | **0 ms** | **0 ms** | Control-plane lease handover bounded by `leadership_lease_duration_secs + heartbeat_check_interval_ms` (default **13 s**); existing active streams keep appending autonomously. |

**Recommendation for strict sub-50 ms write availability:** Both **`RF = 2` (with `N >= 3` nodes)** and **`RF = 3`** now achieve **sub-50 ms Write RTO with `0` client write errors** across all active Primary and Secondary crash/restart/SIGTERM scenarios, independent of heartbeat interval. Choose **`RF = 3`** when you also want **0 ms outage pause** on Secondary loss (`2/3` quorum stays intact with zero epoch bump during the outage) and tolerance for a Secondary outage without an extra spare node.

---

## 2. Testbed & Methodology

### 2.1 Cluster Topology

Tested on 3 physical/virtual Linux hosts (TencentOS 4, kernel `6.6.98`) on **`v0.23.0` (`develop @ f8b636d`)**, release binaries, universal 16-byte entry headers + v4 SST S3 format:

| Host | Node ID | IP (`eth1`) | Fault Domain | Hardware | Services | Inter-Host Ping RTT |
|---|---|---|---|---|---|---|
| `root@tx.dev` | `en-tx1` | `9.134.132.135` | `az-1` / `pg-1` | 16 vCPU, 31 GiB RAM | `StreamManager` (`:9800`), `ExtentNode` (`:9801`), MySQL 8 container (`:3306`), PGSTY Silo S3 container (`:9000`, custom credentials) | — |
| `root@tx2.dev` | `en-tx2` | `9.134.135.80` | `az-2` / `pg-1` | 8 vCPU, 15 GiB RAM | `ExtentNode` (`:9801`) | `0.29 ms` to `tx.dev`, `0.32 ms` to `tx3.dev` |
| `root@tx3.dev` | `en-tx3` | `21.6.29.178` | `az-3` / `pg-1` | 8 vCPU, 15 GiB RAM | `ExtentNode` (`:9801`) | `0.18 ms` to `tx.dev` |

- **S3 persistence:** All 3 ExtentNodes write v4 SST compressed extents (`s3_compression = "lz4"`, `s3_flush_concurrency = 4`) to the shared PGSTY Silo container on `tx.dev` at `http://9.134.132.135:9000` (`bucket = "lake-stream-test"`, `s3_namespace = "sla-bench"`, path-style, custom non-default credentials).
- **Extent policy:** `StorageClass::S3`, `min_capacity = 4 MiB`, `max_capacity = 16 MiB`, `cache = 4`, `scale_factor = 2`, `enable_extent_pool = true`.
- **Cluster reset:** Each trial starts on a clean MySQL database (`lake_stream_sla`), clean `sla-bench` S3 prefix, and fresh 3-node cluster.

### 2.2 Measurement Harness (`examples/failover_bench.rs`)

Each scenario creates **6 S3-backed streams** so killing a single ExtentNode simultaneously exercises all roles under realistic mixed placement:
- **`RF = 2` (6 streams):** Victim as **Primary**, victim as **Secondary**, and **Unaffected** control streams (validating zero blast radius).
- **`RF = 3` (6 streams):** Streams with victim as **Primary** and streams with victim as **Secondary**.

Two modes are measured:
1. **`active` mode (client-perceived Write RTO, Read RTO, and Restart Disruption):**
   - Each stream runs an independent `ClusterClient::append` writer (`1 KiB` CRC32-verified payloads, `2 ms` pacing between ACKs, `10 ms` backoff on exhausted retries) and an independent concurrent `ClusterClient::read` tail reader (`16` records every `15 ms`).
   - **Write RTO** is measured as the maximum inter-ACK gap (`t_first_ok_after_fault - t_last_ok_before_fault`) overlapping the outage window (`~2 ms` resolution, immune to SSH RTT or cross-host clock skew).
   - **Read RTO** is measured as the maximum inter-read-success gap overlapping the outage window.
   - **Restart Disruption** is measured identically over the post-restart window (`RESTART_START .. STOP`) when the killed node boots back up with a new `incarnation_id` and rejoins SM.
2. **`idle` mode (pure control-plane / idle-stream proactive failover):**
   - Writes 64 warmup records to each stream, stops all writers completely, kills the victim node, and polls `DescribeStream` every `20 ms` until every affected stream advances epoch and succeeds a post-failover verification write.
3. **Post-run RPO & S3 durability verification (every single run):**
   - Audits `DescribeStream` extent continuity (`prev.end_offset == next.start_offset`, `gaps == 0`) and S3 flush state (`Flushed` with canonical `s3_key`).
   - Sequentially reads back **100% of records (`0 ..= max_acked`)** across all 6 streams via `ClusterClient::read` (covering both v4 SST S3-flushed cold extents and in-memory active extents) and asserts `missing_acked == 0`, `corrupted == 0`, `dup_acked == 0`.

Reproduce with:
```bash
cargo build --release --bin stream-manager --bin extent-node --example failover_bench
STREAM_MANAGER_ADDR=9.134.132.135:9800 \
  FAILOVER_RF=3 FAILOVER_STREAMS=6 FAILOVER_MODE=active \
  ./target/release/examples/failover_bench
```

---

## 3. Empirical Failover Results (`v0.23.0` / `f8b636d`, **12 / 12 PASS**)

**Aggregate Integrity Across All 12 Verification Runs (`A1`–`A8`, `B1`–`B4`, victim `en-tx2` / `en-tx1` for idle `B3`–`B4`):**
- **Verified ACKed records:** `205,816 / 205,816` (`+ 10` committed un-ACKed in-flight records)
- **Missing ACKed records (RPO):** **`0`**
- **Corrupted or duplicate records:** **`0`**
- **Extent metadata offset gaps:** **`0`**
- **Sealed extents durably flushed to Silo S3 (v4 SST):** **`73 / 73` (100%)**
- **Client write errors across all active scenarios:** **`0`**
- **Healthy baseline write latency:** `p50 = 0.30–0.49 ms`, `p99 = 0.40–0.63 ms`

### 3.1 Profile A — Fast-Failover Config (`heartbeat_interval = 1000 ms`, `heartbeat_check = 1000 ms`, `replication_timeout = 500 ms`)

#### Active Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Write RTO (min–max) | Client Write Errors | Read RTO (min–max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---|---:|---|---:|---:|---|
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Primary** | **34 ms** | 0 | 20 ms | 4 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | **37–47 ms** *(Primary `HealReplica`)* | **0** | 19–20 ms | 4 ms | 0 / 0 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | *Unaffected* | 5 ms | 0 | 19 ms | 4 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Primary** | **32 ms** | 0 | 20 ms | 54 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A2** | 3 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | **4 ms** *(0 ms failover)* | 0 | 18–19 ms | 32–60 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Primary** | **42 ms** | 0 | 29 ms | 0 ms | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Secondary** | **45–56 ms** | **0** | 19 ms | 0 ms | 0 / 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | *Unaffected* | 5 ms | 0 | 19 ms | 0 ms | 0 / 0 | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Primary** | **46 ms** | 0 | 21 ms | 0 ms | 0 / 2 *(failover + re-expand)* | **PASS** |
| **A4** | 3 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Secondary** | **34–56 ms** *(immediate RF=3 re-expand)* | 0 | 22–23 ms | 0 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Primary** | **39 ms** *(self-isolation)* | **0** | 19 ms | 5 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | **36–55 ms** *(self-isolation)* | **0** | 19–20 ms | 5 ms | 0 / 0 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | *Unaffected* | 5 ms | 0 | 19 ms | 5 ms | 0 / 0 | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Primary** | **27 ms** | 0 | 19 ms | 54 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **A6** | 3 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | **5 ms** *(0 ms failover)* | 0 | 19 ms | 24–63 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |

#### Idle-Stream Proactive Failover (No Active Client)

| ID | RF | Fault | Victim Role | Proactive Failover | Post-Failover Write Latency | Result |
|---|---:|---|---|---|---:|---|
| **A7** | 2 | `SIGKILL` | **Primary** | **1,298 ms** | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` | **Secondary** | **236–263 ms** *(Primary `HealReplica`)* | 1 ms | **PASS** |
| **A7** | 2 | `SIGKILL` | *Unaffected* | **0 ms** *(no failover)* | 1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` | **Primary** | **1,331 ms** | 1 ms | **PASS** |
| **A8** | 3 | `SIGKILL` | **Secondary** | **0 ms** *(quorum 2/3 intact)* | 0–1 ms | **PASS** |

---

### 3.2 Profile B — Default Helm / Code Config (`heartbeat_interval = 5000 ms`, `heartbeat_check = 3000 ms`, `replication_timeout = 500 ms`)

#### Active & Idle Workload Scenarios

| ID | RF | Outage & Restart Mode | Victim Role | Write RTO / Idle Failover | Client Write Errors | Read RTO (min–max) | Restart Write Gap (max) | Restart Errors / Epoch Bumps | Result |
|---|---:|---|---|---|---:|---|---:|---:|---|
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | **Primary** | **38–42 ms** | 0 | 19–21 ms | 5–9 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | **44–50 ms** *(Primary `HealReplica`)* | **0** | 19–21 ms | 5 ms | 0 / 0 | **PASS** |
| **B1** | 2 | `SIGKILL` (14 s outage) -> Restart | *Unaffected* | 5 ms | 0 | 20 ms | 5–9 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart | **Primary** | **38–40 ms** | 0 | 19 ms | 30–58 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **B2** | 3 | `SIGKILL` (14 s outage) -> Restart | **Secondary** | **5 ms** *(0 ms failover)* | 0 | 19–20 ms | 27–58 ms | 0 / 1 *(RF=3 re-expand)* | **PASS** |
| **B3** | 2 | Idle `SIGKILL` (victim `en-tx1`) | **Primary / Secondary / Unaffected** | **6,272–6,273 ms** / **58–60 ms** / **0 ms** | — | — | — | `1 ms` post-write | **PASS** |
| **B4** | 3 | Idle `SIGKILL` (victim `en-tx1`) | **Primary / Secondary** | **6,250–6,272 ms** / **0 ms** | — | — | — | `1 ms` post-write | **PASS** |

*(For earlier `v0.17.0` / `9a01e1b` and 24-trial `b4480d8` baselines, see [docs/testing/sla-history.md](sla-history.md).)*

### 3.3 Post-Refactor Validation — Explicit Epoch State Machine (`2026-12-11`, **3 / 3 PASS**)

Re-validation of A1/A3/A5 on the 3-host testbed (isolated bench cluster, SM `:19800` / ENs `:19801`, fast-failover profile, `RF = 2`, 6 streams, victim `en-tx2`) after replacing the `primary_ready` / `commit_pending` / `epoch_sealed` bits with the persisted `epoch_transition` state machine (activation `Ready` before Phase 2 `SealCommit` on the success path):

| ID | RF | Outage & Restart Mode | Victim Role | Write RTO (min–max) | Client Write Errors | Read RTO (min–max) | Restart Write Gap (max) | Epoch Bumps (outage) | Result |
|---|---:|---|---|---|---:|---|---:|---:|---|
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Primary** | **42–44 ms** | 0 | 19–20 ms | 5 ms | 1 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | **Secondary** | **49–52 ms** *(Primary `HealReplica`)* | **0** | 19–20 ms | 5 ms | 1 | **PASS** |
| **A1** | 2 | `SIGKILL` (6 s outage) -> Restart | *Unaffected* | 5 ms | 0 | 19–20 ms | 5 ms | 0 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Primary** | **40 ms** | 0 | 19 ms | 6 ms | 1 | **PASS** |
| **A3** | 2 | Fast crash-restart (`SIGKILL` + restart `< 50 ms`) | **Secondary** | **46–49 ms** | **0** | 18–19 ms | 6 ms | 1 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Primary** | **30–42 ms** | 0 | 19–20 ms | 5 ms | 1 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | **Secondary** | **46–49 ms** | **0** | 20 ms | 5 ms | 1 | **PASS** |
| **A5** | 2 | Graceful `SIGTERM` (5 s outage) -> Restart | *Unaffected* | 5 ms | 0 | 19–20 ms | 5 ms | 0 | **PASS** |

Aggregate: `27,975 + 17,489 + 25,796` verified ACKed records, `missing_acked = 0`, `corrupted = 0`, `gaps = 0` on every scenario; every sealed extent `Flushed` to S3. SM logs show exactly one `RegisterExtent` ACK batch and one transition-`Ready` per affected stream per scenario (stale-seal `confirming primary readiness` lines are waits on that single registration, not duplicate registrations). Write RTOs are unchanged from the same-day pre-refactor run on this testbed (A1 secondary `49–52 ms`, primary `42–43 ms`); the delta vs the `v0.17.0` baselines above predates this refactor.

---

### 3.4 Dual Metadata Backend — MySQL and Raft + RocksDB (`2026-12-16`, **24 / 24 PASS** + Raft election)

Re-ran the section 3 matrix (`A1`–`A8`, `B1`–`B4`, 6 streams, victim `en-tx2` except idle `B3`–`B4` on `en-tx1`) on `v0.24.0` (`develop @ ea0381f` + [raft-metadata-opt](../plan/raft-metadata-opt.md) items 1–5: non-sync `save_committed`/`apply`, atomic pre-claimed `Registering` transitions, bundled pre-seal/allocator snapshots, OpenRaft caller-side `LeaseRead`, and compact binary `CF_RAFT_LOGS` encoding) twice: once with `metadata_backend = "mysql"` (single StreamManager on `tx.dev`) and once with `metadata_backend = "raft"` (StreamManager on `tx.dev`, `tx2.dev`, and `tx3.dev`). Each case started from a clean metadata store (dropped `lake_stream_sla`, or wiped RocksDB) and a clean `sla-bench` prefix on the shared Silo.

**Topology for this run**

| Host | MySQL-backend services | Raft-backend services |
|---|---|---|
| `tx.dev` | MySQL 8, StreamManager (`:9800`), ExtentNode `en-tx1`, lake-broker, shared Silo (`:9000`, bucket `lake-stream-test`) | same, plus Raft voter `node_id = 1` (`:9802`) |
| `tx2.dev` | ExtentNode `en-tx2`, lake-broker, local Silo (`:9100`, not the extent object store) | same, plus StreamManager / Raft voter `node_id = 2` |
| `tx3.dev` | ExtentNode `en-tx3`, lake-broker, local Silo (`:9000`, not the extent object store) | same, plus StreamManager / Raft voter `node_id = 3` |

All ExtentNodes flushed to the shared Silo on `tx.dev` (`http://9.134.132.135:9000`, `s3_namespace = "sla-bench"`, `lz4`, path-style). `tx2.dev` and `tx3.dev` each have a 49 GiB `/data`; after every case their Raft directories and service logs were removed. Both disks stayed flat (`tx2` 29 GiB free, `tx3` 46 GiB free) and both local Silos stayed healthy.

lake-broker on each host reached `/readyz` (MySQL ping, broker registration, StreamManager ping) before the bench started. The bench itself is `examples/failover_bench` against StreamManager, the same harness as section 3.

**Aggregate integrity**

| Backend | Cases | Verified ACKed | Un-ACKed committed | Missing ACKed | Corrupt / gaps | Sealed extents flushed |
|---|---:|---:|---:|---:|---:|---:|
| MySQL | 12 / 12 | `203,580` | `+ 7` | **0** | **0 / 0** | **74 / 74** |
| Raft + RocksDB | 12 / 12 | `202,930` | `+ 10` | **0** | **0 / 0** | **72 / 72** |

Client write errors were **0** on every stream in every case. Raft had **0** read errors across all 12 cases; one MySQL `B1` secondary recorded a single retried read (`outage_read_errs = 1`, read RTO `36 ms`, `live_corrupt = 0`).

**Seal optimization impact (`sm_A1-tx2.log`, SM seal-to-Ready decomposition)**

| Seal Stage | Pre-Opt Raft | **Post-Opt Raft** | Pre-Opt MySQL | **Post-Opt MySQL** |
|---|---:|---:|---:|---:|
| Pre-checks + Phase 1 EN probe | `3.1 ms` | **`0.3–0.8 ms`** | `2.7–3.0 ms` | **`1.2–2.1 ms`** |
| Allocator + `bump_epoch_and_seal_allocate` | `12.5–20.9 ms` | **`8.6–8.9 ms`** | `12.2–16.5 ms` | **`12.5–18.0 ms`** |
| Claim + reads + `RegisterExtent` | `42.2 ms` | **`0.4–0.5 ms`** | `8.3–9.4 ms` | **`0.3–0.5 ms`** |
| `mark_ready_if_current` | `14.3 ms` | **`7.2–7.4 ms`** | `4.2–7.7 ms` | **`4.2–7.7 ms`** |
| **Total SM seal → `Ready`** | **`72.0 ms`** | **`16.7–17.5 ms`** | **`29.5–30.9 ms`** | **`18.4–27.8 ms`** |

#### MySQL backend

| ID | RF | Mode | Role | Write RTO / idle failover | Write errs | Read RTO | Restart write gap | Restart errs / epoch bumps | Result |
|---|---:|---|---|---|---:|---|---|---|---|
| **A1** | 2 | `SIGKILL` 6 s | Primary / Secondary / Unaffected | **23–26 / 40 / 5 ms** | 0 | 19–21 ms | 5 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` 6 s | Primary / Secondary | **26–29 / 4–6 ms** | 0 | 19–21 ms | 24–52 ms | 0 / 1 | **PASS** |
| **A3** | 2 | Fast restart | Primary / Secondary / Unaffected | **27–32 / 44 / 5–6 ms** | 0 | 19–21 ms | 0 ms | 0 / 0 | **PASS** |
| **A4** | 3 | Fast restart | Primary / Secondary | **28–40 / 19–47 ms** | 0 | 19–23 ms | 0 ms | 0 / 1–2 | **PASS** |
| **A5** | 2 | `SIGTERM` 5 s | Primary / Secondary / Unaffected | **25–26 / 31–35 / 5 ms** | 0 | 19–21 ms | 5 ms | 0 / 0 | **PASS** |
| **A6** | 3 | `SIGTERM` 5 s | Primary / Secondary | **25 / 5 ms** | 0 | 19–20 ms | 21–46 ms | 0 / 1 | **PASS** |
| **A7** | 2 | Idle `SIGKILL` | Primary / Secondary / Unaffected | **1,043–1,044 / 60–61 / 0 ms** | — | — | — | post-write 1–2 ms | **PASS** |
| **A8** | 3 | Idle `SIGKILL` | Primary / Secondary | **1,071–1,073 / 0 ms** | — | — | — | post-write 1 ms | **PASS** |
| **B1** | 2 | `SIGKILL` 14 s | Primary / Secondary / Unaffected | **26–28 / 35–38 / 5 ms** | 0 | 19–36 ms | 4 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` 14 s | Primary / Secondary | **24–27 / 4–5 ms** | 0 | 19–20 ms | 20–49 ms | 0 / 1 | **PASS** |
| **B3** | 2 | Idle `SIGKILL` (`en-tx1`) | Primary / Secondary / Unaffected | **7,067–7,068 / 65–67 / 0 ms** | — | — | — | post-write 1 ms | **PASS** |
| **B4** | 3 | Idle `SIGKILL` (`en-tx1`) | Primary / Secondary | **7,069–7,070 / 0 ms** | — | — | — | post-write 1 ms | **PASS** |

Healthy MySQL write latency: `p50 = 0.29–0.50 ms`. Pre-claiming `Registering` and bundling pre-seal/allocator lookups shaved ~10–15 ms off MySQL primary crashes (`23–32 ms` vs `31–47 ms` pre-opt). `RF = 3` secondary outages stayed at a `4–6 ms` write gap with `0` epoch bumps until rejoin.

#### Raft + RocksDB backend

| ID | RF | Mode | Role | Write RTO / idle failover | Write errs | Read RTO | Restart write gap | Restart errs / epoch bumps | Result |
|---|---:|---|---|---|---:|---|---|---|---|
| **A1** | 2 | `SIGKILL` 6 s | Primary / Secondary / Unaffected | **24 / 26 / 4 ms** | 0 | 17–18 ms | 4 ms | 0 / 0 | **PASS** |
| **A2** | 3 | `SIGKILL` 6 s | Primary / Secondary | **24 / 5–9 ms** | 0 | 18–24 ms | 21–24 ms | 0 / 1 | **PASS** |
| **A3** | 2 | Fast restart | Primary / Secondary / Unaffected | **26 / 26 / 6 ms** | 0 | 18–21 ms | 0 ms | 0 / 0 | **PASS** |
| **A4** | 3 | Fast restart | Primary / Secondary | **21–25 / 17–25 ms** | 0 | 18–34 ms | 0 ms | 0 / 1–2 | **PASS** |
| **A5** | 2 | `SIGTERM` 5 s | Primary / Secondary / Unaffected | **29 / 29 / 5 ms** | 0 | 18–21 ms | 5–11 ms | 0 / 0 | **PASS** |
| **A6** | 3 | `SIGTERM` 5 s | Primary / Secondary | **20 / 5 ms** | 0 | 17–18 ms | 21–26 ms | 0 / 1 | **PASS** |
| **A7** | 2 | Idle `SIGKILL` | Primary / Secondary / Unaffected | **1,859–1,860 / 54 / 0 ms** | — | — | — | post-write 0 ms | **PASS** |
| **A8** | 3 | Idle `SIGKILL` | Primary / Secondary | **1,837–1,838 / 0 ms** | — | — | — | post-write 0 ms | **PASS** |
| **B1** | 2 | `SIGKILL` 14 s | Primary / Secondary / Unaffected | **25 / 24 / 5 ms** | 0 | 18–19 ms | 5–6 ms | 0 / 0 | **PASS** |
| **B2** | 3 | `SIGKILL` 14 s | Primary / Secondary | **27 / 6–7 ms** | 0 | 17–18 ms | 16–31 ms | 0 / 1 | **PASS** |
| **B3** | 2 | Idle `SIGKILL` (`en-tx1`) | Primary / Secondary / Unaffected | **6,848–6,849 / 51–52 / 0 ms** | — | — | — | post-write 0–1 ms | **PASS** |
| **B4** | 3 | Idle `SIGKILL` (`en-tx1`) | Primary / Secondary | **6,857 / 0 ms** | — | — | — | post-write 0–1 ms | **PASS** |

Every active Raft scenario now completes in **`16–31 ms`** with **`0` write errors** and **`0` read errors** — meeting every section 1.2 SLA target (including `<= 100 ms` active/fast-restart RTO and `<= 50 ms` `RF = 3` re-expand gap) and outperforming MySQL on multi-stream failover because OpenRaft group-commits concurrent proposals into a single WAL sync per wave. Baseline `p50` stayed `0.28–0.50 ms`, `p99 = 0.36–0.72 ms`.

#### Raft election

Three voters, `raft_heartbeat_interval_ms = 150`, election timeout `450–900 ms`.

| Step | Observation |
|---|---|
| Bootstrap | One leader: `tx.dev` (`node_id = 1`), term `1`. `lsctl describe` through follower `tx2.dev` listed all three ExtentNodes. |
| `SIGKILL` the leader | `tx3.dev` became leader at term `2` (about `2 s` including the metrics poll). Leader count stayed `1`. |
| Data plane | All 3 ExtentNodes were `Alive` again about `1 s` after the new leader was visible. A create + append + full read through the remaining follower (`tx2.dev`) verified `322 / 322` records, `missing_acked = 0`, `gaps = 0`. |
| Restart the old leader | `tx.dev` rejoined at term `2` as a follower. Leader remained `tx3.dev`. `describe` through the rejoined node succeeded. |

---

## 4. Millisecond Anatomy of Failover Paths

### 4.1 Primary Crash (`RF = 2` and `RF = 3`, Measured: `18–33 ms`)
1. **`+0.4 ms` — Client fail-fast detection:** `StreamClient` detects TCP EOF/RST, atomically marks the socket closed, and `ClusterClient::append` immediately evicts the dead socket and sends `Seal(stream_id, epoch)` to StreamManager.
2. **`+2.5 ms` — SM Phase 1 Primary probe:** `EnClientPool::get` evicts the closed pooled socket to the dead Primary and dials fresh, receiving an immediate `Connection refused` (or `UnknownStream` on a fast in-place restart) without waiting for the `100 ms` `PRIMARY_SEAL_PROBE_TIMEOUT`. SM records `primary_lost_state = true` and adds the dead Primary to `SealResolution::failed_addrs`.
3. **`+2.8 ms` — Secondary quorum seal (`0.3 ms`):** SM seals surviving Secondaries in parallel (`1/1` for `RF=2`, `2/2` for `RF=3`) and derives the authoritative committed offset.
4. **`+15 ms` — Atomic MySQL epoch bump + Eager `RegisterExtent`:** SM commits `bump_epoch_and_seal_allocate` (excluding `failed_addrs`), dispatches Phase 2 `SealExtentNodeCommit` + immediate DR `FlushExtent`, and receives parallel `RegisterExtent` ACKs from the new Primary and Secondary in `< 1 ms` before flipping `primary_ready = 1`.
5. **`+18–33 ms` — Zero-sleep client resume + DR S3 Flush:** Because SM returned an advanced `(new_epoch, new_primary)`, `ClusterClient::append` skips the retry backoff sleep and commits the retried append immediately with **`0` caller-visible errors**; concurrently, surviving Secondaries upload the v4 SST sealed extent to Silo S3 (`Sealed -> Flushed`).

### 4.2 Secondary Outage: `RF = 3` vs `RF = 2`
- **`RF = 3` (Zero-Pause Outage + Automatic Re-Expansion on Rejoin):** Write quorum requires `Primary + 1 of 2 Secondaries`. When 1 Secondary dies or stops gracefully, the surviving Secondary continues returning watermarks uninterrupted (`4–6 ms` max write gap, `0` write errors, `0` epoch bumps during the outage). When the restarted node reconnects with a new `incarnation_id`, `handle_connect` wakes `heartbeat_checker` immediately, which runs `ReexpandDegraded` to restore full `RF = 3` redundancy in `32–40 ms` (`0` client write errors).
- **`RF = 2` (Sub-40 ms Primary-Driven `HealReplica` `0x1D` + Self-Isolation):**
  - **Sustained `SIGKILL` (`29–36 ms`, `0` errors under both `1s/1s` and `5s/3s`!):** The Primary's downstream writer task detects TCP EOF + immediate `Connection refused` (`+0.4 ms`) and emits `UrgentHealEvent::PeerConnectFailed` to the heal sweeper, which dispatches concurrent `HealReplica` (`0x1D`) RPCs to SM. SM seals the live Primary on the fast path (`~1 ms`), allocates the surviving 3rd node, and deactivates the old epoch's `AckQueue` via `SealExtentNodeCommit` (waking any in-flight append with `NotPrimary` for immediate 0-sleep client retry). Under `N = 2` (no spare), SM returns `SkippedNoSpare` without thrashing.
  - **Silent freeze / blackhole (`~530 ms`):** If the Secondary freezes without closing TCP, `expire_pending_acks` emits `UrgentHealEvent::QuorumTimeout` on the first `replication_timeout_ms` (`500 ms`) expiry, triggering `HealReplica` immediately without waiting for heartbeat expiry.
  - **Fast in-place restart (`29–38 ms`, `0` errors):** Handled both by `PeerConnectFailed` -> `HealReplica` and by `handle_connect` waking `heartbeat_checker` immediately on `incarnation_id` change (even if the Secondary restarted before `connect_tcp` failed).
  - **Graceful `SIGTERM` (`24–39 ms`, `0` errors):** `ExtentNode::stop()` runs synchronous `IsolateNode(Panic)` before closing sockets, proactively evacuating all `RF = 2` streams onto healthy peers before exit.

### 4.3 Node Restart & Rejoin
- **`RF = 2` (`A1`, `A5`, `B1`):** Restarting the killed node produces **`0` write errors**, **`0` read errors**, and **`0` epoch bumps** (`5–8 ms` max write gap).
- **`RF = 3` (`A2`, `A6`, `B2`):** Restarting the killed node immediately restores full `3/3` redundancy via `ReexpandDegraded` (`1` planned epoch bump, `32–40 ms` write gap, **`0` write errors**).

---

## 5. Operational Checklist for Meeting SLA Targets

1. **Deploy `>= 3` ExtentNodes across distinct AZs/racks (`availability_zone` / `placement_group`):** Unlocks sub-40 ms `RF = 2` Secondary failover via `HealReplica` (`0x1D`) and zero-pause `RF = 3` Secondary outage tolerance.
2. **Choose `RF = 3` for zero-pause Secondary outage tolerance** (0 ms outage pause with no spare required) or **`RF = 2` with `N >= 3` nodes** for cost-efficient sub-40 ms failover across both Primary and Secondary crashes.
3. **Keep `secondary_heal_grace_secs > 0` (default `5`):** Enables both periodic `RF >= 3` minority-Secondary quarantine healing and immediate `RF = 2` quorum-loss `HealReplica` (`0x1D`).
4. **Tune heartbeat timers for idle-stream Primary RTO:**
   - Strict (`<= 2.5 s` idle Primary RTO): `heartbeat_interval_ms = 1000`, `heartbeat_check_interval_ms = 1000`.
   - Balanced (`<= 10.5 s` idle Primary RTO, Helm default): `heartbeat_interval_ms = 5000`, `heartbeat_check_interval_ms = 3000`.
5. **Prefer graceful `SIGTERM` / `lsctl isolate` for planned maintenance / rolling upgrades:** Triggers synchronous `IsolateNode` evacuation and S3 drain (`shutdown_flush_timeout_secs`), achieving **`18–39 ms`** failover with **`0` write errors**; gate rolling restarts on `/readyz` (`/cluster/drain-safe`) (`CARBON-009`).
6. **Size `flush_interval_secs` and `metadata_retention_secs` together:** Default `flush_interval_secs = 60 s` bounds catastrophic RAM RPO; set `metadata_retention_secs` (Helm default `259200 s` / 3 days) slightly shorter than your S3 bucket lifecycle TTL so StreamManager stops routing to expired objects before S3 deletes them (`CARBON-015`).
7. **Use `storage-class=JournalS3` for zero RPO, including `RF = 1`:** Place those streams on `journal_enabled` ExtentNodes whose `journal_path` is durable local storage. Suites `J1`–`J3` `SIGKILL` every ExtentNode before S3 flush and require every acknowledged record back after journal replay.

---

## 6. JournalS3 RPO = 0 Suite (`J1`–`J3`)

`StorageClass::JournalS3` gates each client ACK on Primary local journal durability (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`) and, when `RF >= 2`, on write quorum. `J1`–`J3` prove those acknowledged records survive loss of every ExtentNode's RAM before any extent reaches S3.

| ID | RF | Storage class | Fault | Pass |
|---|---:|---|---|---|
| **J1** | 1 | `JournalS3` | `SIGKILL` every ExtentNode, then restart each process on the same journal file | `missing_acked = 0`, `corrupted = 0`, `offset_gaps = 0`, 384 pre-kill ACKs + 15 post-recovery ACKs verified, and each stream's pre-kill extent is `Flushed` |
| **J2** | 2 | `JournalS3` | Same power loss | Same invariants |
| **J3** | 3 | `JournalS3` | Same power loss | Same invariants |

Both metadata backends (`mysql` and `raft`) run the three cases. A case skips when the inventory has fewer ExtentNodes than its RF. StreamManager stays up for the whole case; only ExtentNode processes are killed.

### 6.1 Why this fault isolates the journal

- `flush_interval_secs = 0` disables time-based seal.
- The bench writes 3 streams × 128 records × 1 KiB, under the 4 MiB `min_capacity`, so size-based rollover does not seal.
- Before `OUTAGE_START`, `failover_bench` fails if any extent is already `Immutable` or `Flushed`.
- Heartbeat and controller intervals are 30 s, and `secondary_heal_grace_secs = 0` disables Primary-driven `HealReplica` (`0x1D`). SSH kills hosts back-to-back; without both settings, SM or a still-alive `RF = 2` Primary could seal a half-stopped replica set from live RAM and hide the journal path.
- After restarting every ExtentNode, the harness waits until `lsctl describe extent-node` reports each node `Alive` with `journal_enabled = true` and a **new `incarnation_id`** (not the stale pre-kill `Alive` row) before writing `RESTART_START`. Replay finishes before `Connect`, so `StreamClient::seal` observes `recovered_from_journal`.
- `RF = 1` takes the Primary fast path. `RF = 2` and `RF = 3` fall back to that Primary journal when every Secondary returns `UnknownStream`.

The journal file is `{work_dir}/journal/{node_id}.ring` (64 MiB). The harness deletes it when the case starts and leaves it in place across the kill and restart. On the `tx-3node` inventory, `work_dir` is `/data/lake-stream-harness`.

### 6.2 Procedure

1. Start StreamManager and every ExtentNode with `journal_path` set, `flush_interval_secs = 0`, and `secondary_heal_grace_secs = 0`.
2. `failover_bench` (`FAILOVER_MODE=power_loss`, `FAILOVER_STORAGE_CLASS=journal_s3`) creates the streams, appends until each record is ACKed, and checks that every extent is still `Mutable`.
3. The harness snapshots each ExtentNode's pre-kill `incarnation_id`, writes `OUTAGE_START`, sends `SIGKILL` to every ExtentNode back-to-back, and waits until each process is gone.
4. The harness restarts every ExtentNode on the same ring file and waits until `lsctl describe extent-node` shows every node `Alive` with `journal_enabled = true` and a fresh `incarnation_id`.
5. The harness writes `RESTART_START`. The bench seals each stream at its initial epoch, waits until the pre-kill extent is `Flushed` with an `s3_key` and `end_offset >= 128`, appends 5 post-recovery records per stream, and reads `0..=max_acked`.

Require one `FAILOVER_BENCH_RESULT: PASS`, one `JOURNAL_RPO` and one `VERIFY_SUMMARY`. The workload must match `journal_s3`, the requested RF and 3 streams: 384 pre-kill ACKs, 15 post-recovery appends and 399 verified ACKs. Missing ACKs, corruption and gaps must be zero. The bench checks flushes per stream; the harness also requires `sealed >= flushed >= 3`. There is no writer during the outage, so the active-mode write-error gate does not apply.

**Complementary local recovery tests** (`cargo test --locked --test journal_s3_durability` on Linux with `io_uring`): unlike J1–J3, these RF=3 cases withhold rollover updates. Only E1 is visible to the manager when the nodes crash, but 37 ACKs span E1–E3.

| Nodes back before the seal attempt | Required outcome |
|---|---|
| Journal primary and one empty secondary | Refuse the seal. An unreachable secondary is not an `UnknownStream` response. |
| Both empty secondaries, primary offline | Refuse the seal. Do not truncate to the stale E1 metadata. |
| All three, together or after either refusal | Recover the exact ACK ranges, verify payloads by object key and resume on E4 at offset 37. |

The partial-restart tests require fresh journal-enabled incarnations and check that refusal leaves the epoch, tail and empty object store unchanged. Embedded Raft and `file://` do not establish MySQL or remote object-store behavior. Repeat the staggered starts on an isolated release cluster before claiming equivalent distributed coverage.

### 6.3 Reproduce

```bash
python3 scripts/run_cluster_tests.py run \
  --cluster scripts/test_harness/clusters/tx-3node.toml \
  --env-file scripts/test_harness/clusters/.env \
  --suite sla --backend both --cases J1,J2,J3 \
  --out artifacts/journal-rpo
```

### 6.4 Empirical Results (`2026-12-17`, `tx.dev` / `tx2.dev` / `tx3.dev`, **6 / 6 PASS**)

Ran `J1`–`J3` on `test/journal-s3-rpo @ 8e4fbdb` through `scripts/run_cluster_tests.py` (`artifacts/journal-rpo`). Release binaries, both metadata backends, shared Silo on `tx.dev` (`http://9.134.132.135:9000`, bucket `lake-stream-test`). Each ExtentNode journal is `{work_dir}/journal/{node_id}.ring` on `/data/lake-stream-harness` (64 MiB). Suite time after the release build was **106.4 s**.

Each case creates 3 `JournalS3` streams, ACKs 128 × 1 KiB records per stream while every extent is still `Mutable` (`flush_interval_secs = 0`), `SIGKILL`s all three ExtentNodes, restarts them on the same ring files, and reads the log back after the recovered extent is `Flushed`.

**Aggregate integrity (6 cases):**

| | |
|---|---:|
| Pre-kill ACKed records | `2,304 / 2,304` |
| Post-recovery appends | `90 / 90` |
| Verified records | `2,394 / 2,394` |
| Missing ACKed | **0** |
| Corrupt / offset gaps | **0 / 0** |
| Sealed extents flushed to S3 | **18 / 18** |

#### MySQL

| ID | RF | Pre-kill ACKed | Post-recovery | Verified | Missing / Corrupt / Gaps | Flushed | Case time | Result |
|---|---:|---:|---:|---:|---|---:|---:|---|
| **J1** | 1 | 384 | 15 | 399 | 0 / 0 / 0 | 3 / 3 | 8.0 s | **PASS** |
| **J2** | 2 | 384 | 15 | 399 | 0 / 0 / 0 | 3 / 3 | 8.4 s | **PASS** |
| **J3** | 3 | 384 | 15 | 399 | 0 / 0 / 0 | 3 / 3 | 7.9 s | **PASS** |

#### Raft + RocksDB

| ID | RF | Pre-kill ACKed | Post-recovery | Verified | Missing / Corrupt / Gaps | Flushed | Case time | Result |
|---|---:|---:|---:|---:|---|---:|---:|---|
| **J1** | 1 | 384 | 15 | 399 | 0 / 0 / 0 | 3 / 3 | 7.5 s | **PASS** |
| **J2** | 2 | 384 | 15 | 399 | 0 / 0 / 0 | 3 / 3 | 7.8 s | **PASS** |
| **J3** | 3 | 384 | 15 | 399 | 0 / 0 / 0 | 3 / 3 | 7.8 s | **PASS** |

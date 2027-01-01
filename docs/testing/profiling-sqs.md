# Distributed SQS — Performance and recovery report

**Updated 2027-01-01 (UTC+8) · v0.32.0 · `opt/sqs`.** Records the latest 6-server × 4-client cloud (`en1..en6.cloud` + `c1..c4.cloud` + `mgr.cloud` MySQL + Tencent COS) unified `lake-broker` (mandatory embedded PS + PM-managed `[[tables]]`) Rust `aws-sdk-sqs` measurements for both `JournalS3` and `S3` storage classes (`opt-5`), plus isolated fault-recovery qualification. Earlier standalone three-host, 5-node cloud, and pre-`opt-4` runs are archived in [profiling-sqs-history.md](profiling-sqs-history.md).

[Architecture](../design.md#sqs-queue-isolation) · [SQS plan](../plan/protocol-sqs.md) · [SQS optimization plan](../plan/opt-sqs.md) · [History](profiling-sqs-history.md) · [SDK setup](../../tests/sqs/sdk/README.md#p9-capacity-matrix) · [Distributed KV baseline](profiling-kv.md)

## 1. Cloud cluster topology & configuration

| Host(s) | Specs | Roles |
| --- | --- | --- |
| `mgr.cloud` | 4 vCPU / 8 GiB | Native MySQL (`3306`), test orchestration |
| `en1..en6.cloud` (6 hosts) | 8 vCPU / 32 GiB, 4 Gbps NIC, ~0.25 ms RTT | 6× `extent-node` (RF=3, Tencent COS object storage; `JournalS3` uses 2 GiB Direct I/O journal, depth 32, 16 GiB RAM budget) + 6× unified `lake-broker` (TLS SQS + SigV4 + embedded PS, 13 PM-managed ranges on `TableId(20)`: 1 directory + 12 uniform queue ranges) + 3-voter Raft SM & 3-voter Raft PM on `en1..en3` |
| `c1..c4.cloud` (4 hosts) | 2 vCPU / 2 GiB, 1.5 Gbps NIC | 4× concurrent Rust `aws-sdk-sqs` (`examples/sqs_cluster_bench`) drivers using 4 distinct SQS accounts with full TLS verification and SigV4 |

### Active cluster tuning (`opt-5`)

- **`[partition]`**: `replication_factor = 3`, `max_in_flight = 1`, `concurrency = 512`, `l0_flush_interval_secs = 30`, `storage_class = "journal_s3"` or `"s3"`.
- **`[partition.slatedb]`**: `l0_sst_size_bytes = 67108864` (`64 MiB`), `max_wal_flushes_before_l0_flush = 65536`, `l0_max_ssts = 48`, `l0_max_ssts_per_key = 32`, `l0_flush_parallelism = 8`, `max_unflushed_bytes = 1073741824` (`1 GiB`), `compactor_poll_interval_ms = 250`, `max_concurrent_compactions = 8` (plumbed to both `CompactorOptions` and `CompactionWorkerOptions`), `min_filter_keys = 64`, `BlockCachePolicy` warming `Data` + `Index` + `Filters` on compaction output (`SR(0)`), and host-level Foyer `SplitCache` (`FoyerCache` 128 MiB meta + optional `FoyerHybridCache` 512 MiB RAM / 4 GiB SSD data via `cache_dir`).
- **`[sqs]`**: `max_active_requests = 512`, `max_outbound_bytes = 268435456` (`256 MiB`), JSON codec (`Message::charge()` uses `2× + 16 KiB` speculative escape budget).

## 2. Latest 6-server × 4-client cloud measurements (`opt-5`)

All `S3` runs below executed consecutively on **one cumulative cluster** (`~3.11M` total messages across **20 `L0 -> SR(0)` SlateDB compactions** on `en1..en6`, `l0_flush_interval_secs = 30`).

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | `JournalS3` (RF=3) | `S3` (RF=3) `opt-5` | Delta vs `opt-4` `S3` |
| --- | --- | ---: | ---: | --- |
| **S0** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs, `opt-4`) | `707.0 msg/s` (send `5.83`, recv `4.26`, del `3.54 ms`) | **`1,201.7 msg/s`** (send `2.75`, recv `2.97`, del `2.33 ms`, max `7.3 ms`, `0` err) | baseline |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | `6,982.4 msg/s` (`104,183` msgs, send `10.4–10.7`, recv `7.6–8.1`, del `6.7–6.9 ms`, max `60.6 ms`, `0` err) | **`10,819.8 msg/s`** (`217,399` msgs, send `4.8–5.1`, recv `5.9–6.3`, del `4.3–4.7 ms`, max `66.6 ms`, `0` err) | `+0.6%` (`S3` **`+55.0%`** vs `JournalS3`) |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | `33,880.2 msg/s` (`513,180` msgs, send `14.2–15.3`, recv `14.2–16.2`, del `11.1–12.3 ms`, max `117–133 ms`, `0` err) | **`44,747.1 msg/s`** (`678,350` msgs, send `7.5–8.9`, recv `9.5–10.7`, del `6.8–7.9 ms`, **max `107–290 ms`**, `0` err, `0` unrec) | **`+136.7%` (`2.37×`)**, **`~15×` lower max** (`S3` **`+32.1%`** vs `JournalS3`) |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | **`43,251.0 msg/s`** (`656,040` msgs, send `7.9–12.6`, recv `9.6–14.1`, del `6.7–11.1 ms`, **max `231–326 ms`**, `0` err, `0` unrec) | **`+115.9%` (`2.16×`)**, **`73×` lower max** (`23.8 s → 326 ms`) |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline 33/67, 12s) | — | **`8,729.8 msg/s` (`545.62 MiB/s` / `~8.7 Gbps` TLS)** (`106,680` msgs, send `14.8–15.2`, recv `14.0–14.8`, del `5.4–5.7 ms`, max `230–400 ms`, `0` err) | **`+36.6%`** (`399.5 → 545.6 MiB/s`) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s, cumulative) | `96,785.5 msg/s` (`94.52 MiB/s`, `1,166,450` msgs, send p50 `21.8–32.9`, p99 `76.8–86.0`, max `108–114 ms`, `0` err) | **`120,047.1 msg/s` (`117.24 MiB/s`)** (`1,450,200` msgs, send p50 `11.0–12.3`, p99 `137–141`, **max `175–177 ms`**, `0` err, after 3.11M msgs & 20 compactions) | **`+40.6%`** (`S3` **`+24.0%`** vs `JournalS3`) |

- **Elimination of `S3` compaction stalls**: in `opt-4`, `BlockCachePolicy::default()` omitted `Data` blocks from compaction output (`SR(0)`), `MokaCache` lacked single-flight `fetch_*` deduplication, `PartitionStore::scan_at` disabled `cache_blocks`, and `run_group_commit_loop` / `multi_get_at` performed sequential key lookups. Fixing all five in `opt-5` eliminated the `2–23.8 s` COS compaction tail completely (`max <= 326 ms` across 20 `L0 -> SR(0)` compactions) and restored `S3` to **`+24%` to `+55%`** ahead of `JournalS3` across every workload.

### 2B. Shared Host-Level Foyer Hybrid SSD Cache Validation (`888a537a`, `/data` NVMe)

Re-verified after replacing per-range Moka + `SingleFlightCache` with a **shared host-level Foyer `SplitCache`** owned by `PartitionServer` (`128 MiB` in-memory `FoyerCache` for `Index`/`Filters` + `512 MiB` RAM / `4 GiB` `/data` NVMe SSD `FoyerHybridCache` for `Data` blocks via `partition.slatedb.cache_dir`, scoped by `db_cache_id = range.id.0`):

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges `0x5350`/`0x5351`) | `JournalS3` (Foyer SSD, 12 compactions) | `S3` (Foyer SSD, 25 compactions, co-hosted w/ MQTT) | Notes |
| --- | --- | ---: | ---: | --- |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | **`6,557.3 msg/s`** (`max 40–53 ms`, `0` err) | **`10,080.6 msg/s`** (`max 47–60 ms`, `0` err) | Parity with `opt-5` Moka |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | **`32,241.5 msg/s`** (`max 142–179 ms`, `0` err) | **`44,854.7 msg/s`** (`43.80 MiB/s`, `max 130–220 ms`, `0` err) | Beats `opt-5` Moka (`44.7k`) |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | **`36,811.0 msg/s`** (`35.95 MiB/s`, `0` err, `0` unrec) | Co-hosted w/ 12 MQTT ranges |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline 33/67, 12s) | — | **`10,018.4 msg/s` (`626.15 MiB/s` / `~10.0 Gbps` TLS)** | **`+14.8%`** vs `opt-5` (`545.6 MiB/s`) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s, cumulative) | **`98,175.7 msg/s`** (`95.87 MiB/s`, `max 141–153 ms`, `0` err) | **`98,717.5 msg/s`** (`96.40 MiB/s`, `0` err) | `JournalS3` **`+1.4%`** vs `opt-5` (`96.8k`) |

- **Local SSD tier persistence on graceful shutdown**:
  - `S3` (co-hosted MQTT + SQS, 25 SlateDB compactions): all 6 brokers flushed **`230.0 – 348.7 MB` per host (`1.67 GB` total)** to `/data` NVMe in **`144.6 – 223.4 ms`** (`65M – 145M` on disk).
  - `JournalS3` (SQS-only, 12 SlateDB compactions): all 6 brokers flushed **`133.7 – 235.8 MB` per host (`1.21 GB` total)** to `/data` NVMe in **`96.3 – 162.8 ms`** with zero Direct I/O journal contention (`98.2k msg/s`, `max 141–153 ms`).

### 2C. `opt-perf` Cloud Results: Owner-Broker Affinity + Lock-Split `ReceiveMessage` + Pipelined Group Commit (`max_in_flight = 4`)

Measured on **6 servers (`en1..en6.cloud`) × 4 clients (`c1..c4.cloud`)** with Foyer NVMe `cache_dir`, HMAC-authenticated SQS owner-broker affinity over `BrokerMesh`, `read_payloads` moved outside `coord.commit_lock`, `PartitionStore` pipelined group commit (`max_in_flight = 4`), `POOL_LANES = 8`, and `sqs.max_active_requests = 1024`:

| Run | Workload (`c1..c4` → `en1..en6`, TLS + SigV4) | `JournalS3` (`12q` ranges) | `S3` (`12q` ranges) | `S3` (`24q` ranges) | Delta vs §2B Foyer Baseline |
| --- | --- | ---: | ---: | ---: | --- |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | **`8,384.0 msg/s`** (send `8.9–9.2`, recv `6.3–6.6`, del `5.8–6.1 ms`, `0` err) | **`14,083.2 msg/s`** (send `4.1–4.2`, recv `4.4–4.5`, del `3.4–3.5 ms`, `0` err) | — | **`S3` `+39.7%`**, **`JournalS3` `+27.9%`** |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | **`39,621.2 msg/s`** (`599,790` msgs, send `11.9–12.2`, recv `10.2–10.8`, del `7.8–8.3 ms`, `0` err) | **`47,794.9 msg/s`** (`724,760` msgs, send `5.8–6.2`, recv `6.5–6.9`, del `4.6–4.8 ms`, `0` err) | **`68,003.1 msg/s` (`66.41 MiB/s`)** (`1,029,800` msgs, send `5.6–5.8`, recv `5.9–6.1`, del `4.2–4.3 ms`, `0` err) | **`S3 24r` `+51.6%` (`3.60×` vs `opt-4`)**, **`JournalS3` `+22.9%`** |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | **`44,074.3 msg/s`** (`671,910` msgs, send `4.9–5.5`, recv `5.5–6.0`, del `3.8–4.2 ms`, `0` err) | **`54,908.9 msg/s` (`53.63 MiB/s`)** (`834,290` msgs, send `5.2–5.7`, recv `5.9–6.2`, del `3.8–4.2 ms`, `0` err) | **`S3 24r` `+49.2%`** (`+19.7%` at 12r) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s) | **`98,241.4 msg/s`** (`1,188,790` msgs, send p50 `11.0–11.6 ms`, `0` err) | **`112,459.6 msg/s`** (`1,365,410` msgs, send p50 `6.0–7.4 ms`, `0` err) | **`163,952.3 msg/s` (`160.11 MiB/s`)** (`1,977,470` msgs, send p50 `5.8–6.4 ms`, `0` err) | **`S3 24r` `+66.1%`** (`+13.9%` at 12r) |

- *Large-payload send forwarding cap (`MAX_FORWARD_SEND_BYTES = 64 KiB`)*: forwarding 640 KiB `SendMessageBatch` JSON payloads (`S4`) over `BrokerMesh` doubled intra-cluster NIC bandwidth (`626 → 351 MiB/s`), so sends exceeding `64 KiB` execute directly on the receiving broker while small/metadata-bound batches (`<= 64 KiB`) and all `ReceiveMessage`/`DeleteMessage*`/`ChangeMessageVisibility*` calls use owner-broker affinity.

## 3. Active optimizations in `opt-5`

1. **Shared host-level Foyer hybrid `SplitCache`, `SR(0)` block-cache warming, and `CompactionWorkerOptions`** (`partition-server/src/{cache,host,storage}.rs`): replaces per-range Moka with one host-level Foyer `SplitCache` (`FoyerCache` in-memory `meta_cache` + optional RAM/SSD `FoyerHybridCache` `block_cache` via `partition.slatedb.cache_dir`, native `get_or_fetch` single-flight dedup, `db_cache_id = range.id.0`, `flush_cache_to_disk()` on retirement, and `db_cache.close()` on shutdown), warms `Data` + `Index` + `Filters` on `L0 -> SR(0)` compaction output, lowers `min_filter_keys` to `64`, and plumbs `compactor_poll_interval_ms` / `max_concurrent_compactions` to `CompactionWorkerOptions`.
2. **Parallel `PartitionStore` group-commit prefetch, parallel `multi_get_at`, and cached `scan_at`** (`partition-server/src/store.rs`): prefetches all unique receipt and conditional keys across a write wave concurrently before deterministic in-memory CAS evaluation, executes `multi_get_at` concurrently, and sets `ScanOptions::cache_blocks = true`.
3. **Configurable `SlateDbConfig` (`partition.slatedb.*`)** plumbed through `PartitionConfig` → `HostConfig` → `RangeConfig` → `open_db`.
4. **Engine-level `PartitionStore::DeadGapIndex` + SQS `ScanFloors` & `commit_epoch`**: eliminates SlateDB memtable tombstone scan amplification and cuts PS CAS conflicts by >99.7%.
5. **Chunked `kv.multi_get` & `[Q, H, F/""]` prefetch**: replaces `N` parallel `kv.get` RPCs with chunked `kv.multi_get`, coalesces `[Q, H, F/""]` on cached queue names, and reuses prefetched `Tenant` revisions under `commit_epoch`.
6. **`GET T` eliminated on `DeleteMessage` & `DeleteMessageBatch`**: replaced with `H`/`Q`/`M`-fenced unconditional `Mutation::delete(t_key)`.
7. **Batched & contiguous ExtentNode I/O**: `PayloadLog::append_batch` on send, `PayloadLog::read_batch` (one `read_extent_bounded` RPC per contiguous stride-1 run, with eviction and per-item fallback) on receive, and per-stream `ExtentInfo` caching.
8. **Per-queue `QueueCoordinator` coalescing, cached daily AWS SigV4 signing keys (`Auth::fast_signature`), configurable `[sqs]` admission limits, and JSON-aware `Message::charge()`**.

## 4. Isolated fault & recovery qualification

Running `bash tests/sqs/sdk/run-isolated.sh` on `5ca10ec2` passed all **6/6** tests (`distributed_sqs_qualification`, `distributed_tls_sdk_and_cold_recovery`, `unified_broker_isolates_queues_across_restart`, plus 3 non-ignored checks):

- Reconciled **91/91** messages with **`0` SDK retries** and `0.0` error rate across both broker restarts, PM quorum loss/restore, active payload EN primary termination, SM quorum loss, fenced replacement embedded-PS reopen, delayed receive reply, stale deletion, and skewed SigV4 timestamps.
- The 40-message delayed timer sample measured **`816.22 ms` p99** (`749.99 ms` p50, **`0` retries**) — well under the 1 s target (down from `1,518 ms` p99 / 1 retry in the historical baseline).

## 5. Reproduction

### Rust `aws-sdk-sqs` cluster benchmark (`examples/sqs_cluster_bench.rs`)

Build the driver and point it at one or more TLS SQS `lake-broker` endpoints (`rustls`/`webpki` requires `AWS_CA_BUNDLE` to be a CA certificate with `basicConstraints=critical,CA:TRUE` signing a leaf cert with matching IP/DNS SANs):

```sh
cargo build --release --example sqs_cluster_bench

# S2-bal: balanced 33/67 pipeline (run concurrently on each client host)
LAKE_SQS_ACCESS_KEY_ID=... LAKE_SQS_SECRET_ACCESS_KEY=... AWS_CA_BUNDLE=/path/to/ca.pem \
  /path/to/sqs_cluster_bench \
    --endpoints https://172.17.0.9:19324,https://172.17.0.15:19324,https://172.17.0.4:19324,https://172.17.0.5:19324,https://172.17.0.3:19324,https://172.17.0.2:19324 \
    --mode pipeline --queues 48 --workers 60 --batch 10 --size 1024 \
    --duration-secs 15 --producer-pct 33 --skip-id-set
```

### Boto3 SDK matrix & isolated failure suite

Use the [SDK prerequisites](../../tests/sqs/sdk/README.md) for the disposable capacity matrix or the separate loopback-only [failure job](../../tests/sqs/sdk/README.md#p9-isolated-failure-qualification):

```sh
cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
bash tests/sqs/sdk/run-isolated.sh
```

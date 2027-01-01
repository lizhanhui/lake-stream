# Distributed SQS — Performance and recovery report

**Updated 2027-01-01 (UTC+8) · v0.32.0 · `opt/sqs` (`5ca10ec2`).** Records the latest 6-server × 4-client cloud (`en1..en6.cloud` + `c1..c4.cloud` + `mgr.cloud` MySQL + Tencent COS) unified `lake-broker` (mandatory embedded PS + PM-managed `[[tables]]`) Rust `aws-sdk-sqs` measurements for both `JournalS3` and `S3` storage classes (`opt-4`), plus isolated fault-recovery qualification. Earlier standalone three-host, 5-node cloud, and pre-`opt-4` runs are archived in [profiling-sqs-history.md](profiling-sqs-history.md).

[Architecture](../design.md#sqs-queue-isolation) · [SQS plan](../plan/protocol-sqs.md) · [SQS optimization plan](../plan/opt-sqs.md) · [History](profiling-sqs-history.md) · [SDK setup](../../tests/sqs/sdk/README.md#p9-capacity-matrix) · [Distributed KV baseline](profiling-kv.md)

## 1. Cloud cluster topology & configuration

| Host(s) | Specs | Roles |
| --- | --- | --- |
| `mgr.cloud` | 4 vCPU / 8 GiB | Native MySQL (`3306`), test orchestration |
| `en1..en6.cloud` (6 hosts) | 8 vCPU / 32 GiB, 4 Gbps NIC, ~0.25 ms RTT | 6× `extent-node` (RF=3, Tencent COS object storage; `JournalS3` uses 2 GiB Direct I/O journal, depth 32, 16 GiB RAM budget) + 6× unified `lake-broker` (TLS SQS + SigV4 + embedded PS, 13 PM-managed ranges on `TableId(20)`: 1 directory + 12 uniform queue ranges) + 3-voter Raft SM & 3-voter Raft PM on `en1..en3` |
| `c1..c4.cloud` (4 hosts) | 2 vCPU / 2 GiB, 1.5 Gbps NIC | 4× concurrent Rust `aws-sdk-sqs` (`examples/sqs_cluster_bench`) drivers using 4 distinct SQS accounts with full TLS verification and SigV4 |

### Active cluster tuning (`opt-4`)

- **`[partition]`**: `replication_factor = 3`, `max_in_flight = 1`, `concurrency = 512`, `l0_flush_interval_secs = 30`, `storage_class = "journal_s3"` or `"s3"`.
- **`[partition.slatedb]`**: `l0_sst_size_bytes = 67108864` (`64 MiB`), `max_wal_flushes_before_l0_flush = 65536`, `l0_max_ssts = 48`, `l0_max_ssts_per_key = 32`, `l0_flush_parallelism = 8`, `max_unflushed_bytes = 1073741824` (`1 GiB`), `compactor_poll_interval_ms = 250`, `max_concurrent_compactions = 8`.
- **`[sqs]`**: `max_active_requests = 512`, `max_outbound_bytes = 268435456` (`256 MiB`), JSON codec (`Message::charge()` uses `2× + 16 KiB` speculative escape budget).

## 2. Latest 6-server × 4-client cloud measurements (`opt-4`, `5ca10ec2`)

| Run | Workload (`c1..c4` → `en1..en6`, 13 ranges) | `JournalS3` (RF=3) `opt-4` | `S3` (RF=3) `opt-4` | Key Delta vs Pre-`opt-4` |
| --- | --- | ---: | ---: | --- |
| **S0** | 1 broker, `1q, 1w, 10e, 1 KiB` (drain, 2k msgs) | `707.0 msg/s` (send `5.83`, recv **`4.26`**, del **`3.54 ms`**) | **`1,201.7 msg/s`** (send **`2.75`**, recv **`2.97`**, del **`2.33 ms`**, max `7.3 ms`, `0` err) | `S3` **`+40.5%`**, recv **`-36%`**, del **`-34%`** |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | **`6,859.1 msg/s`** (`101,990` msgs, send `10.7`, recv `7.9`, del `6.8 ms`, `0` err, CPU **`31–38%`**) | **`10,751.4 msg/s`** (`218,183` msgs, send `4.7–4.9`, recv `5.7–5.9`, del `4.2–4.4 ms`, `0` err, CPU `46–71%`) | `S3` `+6.7%`, `JournalS3` CPU **`-16%`** |
| **S2-50/50** | `192q, 192w (4×48), 10e, 1 KiB` (pipeline 50/50, 15s) | — | `10,788.8 msg/s` (`992,730` msgs, send `7.7–11.2`, recv `14.3–17.7`, del `5.4–7.7 ms`, `0` err, `0` unrec) | `0` err, producer-heavy backlog (`993k` msgs) |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | **`37,580.9 msg/s`** (`569,020` msgs, send `15.0–16.4`, recv `15.1–18.0`, del `11.1–12.8 ms`, **`max = 96–117 ms`**, **`0` err**, CPU `39–49%`) | `18,906.1 msg/s` (`381,400` msgs, send `6.2–6.5`, recv `7.7–8.0`, del `5.3–5.6 ms`, `0` err, `2–4 s` COS flush tail*) | `JournalS3` **`+12%`** (`33.5k → 37.6k`), **0 drain tail**; `S3` `+75%` vs 50/50 |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | `20,036.5 msg/s` (`630,530` msgs, send `9.3–11.3`, recv `11.0–13.1`, del `8.1–9.9 ms`, **`0` err**, `0` unrec) | **`2.55×`** vs `opt-3` `S2b` (`7,851 msg/s`, `0` err vs `650` unrec) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s) | **`103,123.5 msg/s` (`100.7 MiB/s`)** (`1,242,210` msgs, send p50 `28–32 ms`, p99 `68–77 ms`, **`max = 97–107 ms`**, **`0` err**, CPU `32–39%`) | `85,384.5 msg/s` (`1,145,020` msgs, send p50 `7.3–9.1 ms`, **`0` err**, after 3.4M cumulative msgs) | `JournalS3` **`+39.8%`** (`73.8k → 103.1k`), **`28×` lower max latency** |
| **S4** | `96q, 72w (4×18), 10e, 64 KiB` (pipeline 33/67, 12s) | — | **`6,391.5 msg/s` (`399.5 MiB/s` / `~6.4 Gbps` TLS)** (`85,950` msgs, send `14.4`, recv `13.9`, del `5.1 ms`, `0` unrec) | Clean 4-NIC saturation |

- **PS CAS conflicts (`S3` cumulative across 3.4M messages)**: `3,922` conflicts across `1,382,500` PS writes (**`0.284%`**), `10,147,142` total PS reads.
- *Observation on `S3` periodic multi-second tail (`S2`/`S2b`): while `JournalS3` achieved `37.6k msg/s` full pipeline and `103.1k msg/s` durable send-only with flat `~100 ms` max latency, `S3` running 6 consecutive tests on one cluster (~3.4M cumulative messages with `l0_flush_interval_secs = 30`) still exhibited synchronous multi-second stalls (`2–23 s`) when `flush_dirty_memtables()` and SlateDB compaction uploaded accumulated SSTs to Tencent COS simultaneously.*

## 3. Active optimizations in `opt-4`

1. **Configurable `SlateDbConfig` (`partition.slatedb.*`)** plumbed through `PartitionConfig` → `HostConfig` → `RangeConfig` → `open_db`.
2. **Engine-level `PartitionStore::DeadGapIndex` + SQS `ScanFloors` & `commit_epoch`**: eliminates SlateDB memtable tombstone scan amplification and cuts PS CAS conflicts by >99.7%.
3. **Chunked `kv.multi_get` & `[Q, H, F/""]` prefetch**: replaces `N` parallel `kv.get` RPCs with chunked `kv.multi_get`, coalesces `[Q, H, F/""]` on cached queue names, and reuses prefetched `Tenant` revisions under `commit_epoch`.
4. **`GET T` eliminated on `DeleteMessage` & `DeleteMessageBatch`**: replaced with `H`/`Q`/`M`-fenced unconditional `Mutation::delete(t_key)`.
5. **Batched & contiguous ExtentNode I/O**: `PayloadLog::append_batch` on send, `PayloadLog::read_batch` (one `read_extent_bounded` RPC per contiguous stride-1 run, with eviction and per-item fallback) on receive, and per-stream `ExtentInfo` caching.
6. **Per-queue `QueueCoordinator` coalescing, cached daily AWS SigV4 signing keys (`Auth::fast_signature`), configurable `[sqs]` admission limits, and JSON-aware `Message::charge()`**.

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

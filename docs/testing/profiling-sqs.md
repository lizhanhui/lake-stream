# Distributed SQS — Performance and recovery report

**Updated 2027-01-01 (UTC+8) · v0.33.0.** Latest 6-server × 4-client cloud measurements for the unified `lake-broker` SQS endpoint, plus isolated fault-recovery qualification. Earlier cloud, three-host, and pre-optimization runs are archived in [profiling-sqs-history.md](profiling-sqs-history.md).

[Architecture](../design.md#sqs-queue-isolation) · [SQS plan](../plan/protocol-sqs.md) · [SQS optimization plan](../plan/opt-sqs.md) · [History](profiling-sqs-history.md) · [SDK setup](../../tests/sqs/sdk/README.md#p9-capacity-matrix) · [Distributed KV baseline](profiling-kv.md)

## 1. How to read the workloads

Lake Stream SQS is a message queue. A producer **sends** a message into a queue. A consumer **receives** that message, then **deletes** it so it is not handed out again. The benchmarks below measure how many of those messages the cluster can move per second, and how long each send, receive, or delete takes.

Each result row uses a short label such as `192q, 240w (4×60), 10e, 1 KiB`:

| Label | Meaning in plain language |
| --- | --- |
| **`192q`** | 192 queues were created for the test. More queues spread work across the cluster. |
| **`240w`** | 240 workers ran at the same time. A worker is one independent client loop that keeps sending or receiving. |
| **`4×60`** | Those 240 workers were split across **4 client machines**, 60 workers each. |
| **`10e`** | Each request carried **10 messages**. SQS allows at most 10 messages in one send, receive, or delete batch. `1e` means one message per request. |
| **`1 KiB`** | Each message body was 1,024 bytes. |

The named runs answer different questions:

| Run | What it measures | Typical setup |
| --- | --- | --- |
| **S1** | Cost of handling **one message per request** while producers and consumers run together. | `192q, 192w, 1e, 1 KiB`, half send / half receive, 12 seconds |
| **S2-bal** | Everyday mixed traffic: producers send, consumers receive and delete, using 10-message batches. | `192q, 240w, 10e, 1 KiB`, 33% send / 67% receive, 15 seconds |
| **S2b-bal** | Same mixed traffic as S2-bal, with more workers, to see whether extra concurrency still helps. | `192q, 360w, 10e, 1 KiB`, 33% send / 67% receive, 15 seconds |
| **S3** | Peak **send-only** ingest: how fast the cluster can accept messages when nobody is reading yet. | `192q, 320w, 10e, 1 KiB`, send-only, 12 seconds |

Two other phrases appear in the tables:

- **Pipeline** means producers and consumers run at the same time. **50/50** splits workers evenly. **33/67** gives more workers to receiving, because receive-plus-delete is slower than send; that keeps the queues from filling up during the run.
- **Send-only** means only producers run. After the timed send window, the test queues are deleted so the next run starts clean.
- The run named **S3** is the send-only ingest test. The storage class named **`S3`** is a different thing: it is one of the two ways the cluster stores writes.

How to read the numbers:

- **`msg/s`**: messages completed per second. Higher is faster.
- **`send` / `recv` / `del`**: typical time for one send, receive, or delete request, in milliseconds. Lower is faster.
- **`JournalS3`**: each write is stored on a local disk journal, then copied to object storage.
- **`S3`**: each write waits for copies on several servers in memory, then flushes to object storage. This is usually faster for SQS.
- **`12q` / `24q` ranges**: queue metadata is split into 12 or 24 slices across the 6 servers. More slices can raise throughput.

## 2. Cloud cluster used for the latest run

| Host(s) | Specs | Roles |
| --- | --- | --- |
| `mgr.cloud` | 4 vCPU / 8 GiB | Native MySQL (`3306`), test orchestration |
| `en1..en6.cloud` (6 hosts) | 8 vCPU / 32 GiB, 4 Gbps NIC, ~0.25 ms RTT | 6× `extent-node` (RF=3, Tencent COS) + 6× unified `lake-broker` (TLS SQS + SigV4 + embedded partition server). Latest suite measured both 12 and 24 queue-metadata ranges. |
| `c1..c4.cloud` (4 hosts) | 2 vCPU / 2 GiB, 1.5 Gbps NIC | 4× concurrent Rust `aws-sdk-sqs` drivers (`examples/sqs_cluster_bench`), each with its own SQS account, TLS, and SigV4 |

Latest-run settings: RF=3, `partition.max_in_flight = 4`, Foyer hybrid cache on `/data` NVMe, SQS owner-broker forwarding, `sqs.max_active_requests = 1024`, and `JournalS3` or `S3` storage.

## 3. Latest benchmark results

Measured on the cluster above after owner-broker affinity, lock-split `ReceiveMessage`, and pipelined partition-server group commit. All listed runs completed with **0 errors**.

| Run | Workload | `JournalS3` (12 ranges) | `S3` (12 ranges) | `S3` (24 ranges) |
| --- | --- | ---: | ---: | ---: |
| **S1** | `192q, 192w (4×48), 1e, 1 KiB` (pipeline 50/50, 12s) | **`8,384.0 msg/s`** (send `8.9–9.2`, recv `6.3–6.6`, del `5.8–6.1 ms`) | **`14,083.2 msg/s`** (send `4.1–4.2`, recv `4.4–4.5`, del `3.4–3.5 ms`) | — |
| **S2-bal** | `192q, 240w (4×60), 10e, 1 KiB` (pipeline 33/67, 15s) | **`39,621.2 msg/s`** (`599,790` msgs, send `11.9–12.2`, recv `10.2–10.8`, del `7.8–8.3 ms`) | **`47,794.9 msg/s`** (`724,760` msgs, send `5.8–6.2`, recv `6.5–6.9`, del `4.6–4.8 ms`) | **`68,003.1 msg/s` (`66.41 MiB/s`)** (`1,029,800` msgs, send `5.6–5.8`, recv `5.9–6.1`, del `4.2–4.3 ms`) |
| **S2b-bal** | `192q, 360w (4×90), 10e, 1 KiB` (pipeline 33/67, 15s) | — | **`44,074.3 msg/s`** (`671,910` msgs, send `4.9–5.5`, recv `5.5–6.0`, del `3.8–4.2 ms`) | **`54,908.9 msg/s` (`53.63 MiB/s`)** (`834,290` msgs, send `5.2–5.7`, recv `5.9–6.2`, del `3.8–4.2 ms`) |
| **S3** | `192q, 320w (4×80), 10e, 1 KiB` (`send-only`, 12s) | **`98,241.4 msg/s`** (`1,188,790` msgs, send p50 `11.0–11.6 ms`) | **`112,459.6 msg/s`** (`1,365,410` msgs, send p50 `6.0–7.4 ms`) | **`163,952.3 msg/s` (`160.11 MiB/s`)** (`1,977,470` msgs, send p50 `5.8–6.4 ms`) |

In this latest suite, mixed 1 KiB traffic peaked at **`68,003 msg/s`** (S2-bal, `S3`, 24 ranges). Send-only ingest peaked at **`163,952 msg/s`** (S3, `S3`, 24 ranges). Single-message pipeline traffic reached **`14,083 msg/s`** on `S3` with 12 ranges.

## 4. Isolated fault and recovery qualification

Running `bash tests/sqs/sdk/run-isolated.sh` passed all **6/6** tests (`distributed_sqs_qualification`, `distributed_tls_sdk_and_cold_recovery`, `unified_broker_isolates_queues_across_restart`, plus 3 non-ignored checks):

- Reconciled **91/91** messages with **`0` SDK retries** and `0.0` error rate across both broker restarts, PM quorum loss/restore, active payload EN primary termination, SM quorum loss, fenced replacement embedded-PS reopen, delayed receive reply, stale deletion, and skewed SigV4 timestamps.
- The 40-message delayed timer sample measured **`816.22 ms` p99** (`749.99 ms` p50, **`0` retries**) — well under the 1 s target.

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

`--queues 48 --workers 60` on each of 4 client hosts produces the cluster-wide `192q, 240w (4×60)` S2-bal shape. `--batch 10` is the `10e` setting.

### Boto3 SDK matrix & isolated failure suite

Use the [SDK prerequisites](../../tests/sqs/sdk/README.md) for the disposable capacity matrix or the separate loopback-only [failure job](../../tests/sqs/sdk/README.md#p9-isolated-failure-qualification):

```sh
cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
bash tests/sqs/sdk/run-isolated.sh
```

# Distributed SQS — Performance and recovery report

**2026-12-31 (UTC+8) · v0.32.0 · `6207eea1` plus the P9 working tree.** The three-host capacity run is in progress. A separate single-host fault suite passed. Neither result establishes a production capacity envelope.

> Historical standalone SQS topology. These measurements do not qualify the unified Kafka/MQTT/SQS broker or embedded-host failover.

[Architecture](../design.md#sqs-queue-isolation) · [SQS plan](../plan/protocol-sqs.md) · [SDK setup](../../tests/sqs/sdk/README.md#p9-capacity-matrix) · [Distributed KV baseline](profiling-kv.md)

## 1. Three-host topology

| Host | CPU / RAM | Roles |
|---|---|---|
| tx.dev | 16 vCPU / 31 GiB | Driver, two TLS SQS brokers, one PS serving the full table, SM voter 1, PM voter 1, EN 1 |
| tx2.dev | 8 vCPU / 15 GiB | SM voter 2, PM voter 2, EN 2 |
| tx3.dev | 8 vCPU / 15 GiB | SM voter 3, PM voter 3, EN 3 |

- Release binaries, Rust 1.101, JSON Standard queues, Boto3/Botocore 1.44.18 with normal SDK retries, TLS verification and SigV4. A single origin alternates new TLS connections between replicas. This does not guarantee that each operation crosses brokers.
- The capacity runner adapted the then-current SQL-free integration fixture outside the source tree. Each row starts fresh Raft state and a new cluster. The hosts use private loopback-only network namespaces and SSH forwarding for inter-host RPCs. The coordinator relays traffic between the other nodes. Connection tracing checks for database access. These results include forwarding and tracing overhead; they are **not** direct NIC throughput.
- RF3 `JournalS3` on separate physical hosts. Each EN uses a private 2 GiB journal on `/data`, depth 16, 2 MiB maximum batch, buffered I/O, 600 s flush interval and 1,800 s flushed-cache TTL. Object directories are host-local filesystems, not shared S3. The run measures the hot path, not recovery after losing access to a host's object directory.
- PS concurrency 128, one in-flight WAL write, one range. Unlike the six-range KV report, this compares queue fan-out **without scaling out PS hosts**. No SQL, broker mesh or shared Kafka/MQTT deployment participates.

## 2. Method

The [workload](../../tests/sqs/sdk/workload.py) defines 30 valid Standard combinations and five additional hot-queue probes. Each case requests 1,000 send calls. Across the full manifest that is 35,000 calls, 143,000 planned messages, 10,689,536,000 logical payload bytes and 15,020 disposable queues. A ten-entry batch of 1 MiB messages exceeds the aggregate limit and is excluded.

1. Create fresh queues, then send in round-robin queue order. Except for the wake probe, drain after all sends complete. In a 1,000-queue case, each queue receives one send call; this measures breadth, not sustained per-queue pressure.
2. Verify each accepted message ID, destination, entry-specific body and MD5. Count only deletes acknowledged within the conservative lease budget. Fail on errors, incomplete batches, unexpected duplicates or missing IDs. Failed rows are not capacity estimates. An unreconciled count after a client abort is **not** evidence of data loss.
3. Measure deleted messages divided by workload wall time. The clock includes workload checks, parks and retries but excludes provisioning, queue creation, teardown and cluster startup. Dwell starts at send acknowledgement and includes the remaining send phase. API percentiles are per SDK call, not per entry. CPU is client process time, not host utilization.

## 3. Three-host measurements

| Case | Queues | Workers | Entries | KiB/entry | Accepted / delivered / deleted | SDK retries | Msg/s | Send p50 / p95 / p99 ms | Receive p50 / p95 / p99 ms | Delete p50 / p95 / p99 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|
| 16 | 1,000 | 1 | 1 | 1 | 1,000 / 1,000 / 1,000 | 0 | 44.53 | 9.30 / 15.58 / 24.28 | 6.62 / 9.18 / 12.91 | 4.91 / 6.72 / 8.63 |
| 17 | 1,000 | 1 | 1 | 64 | 1,000 / 1,000 / 1,000 | 0 | 9.10 | 54.16 / 59.99 / 66.69 | 48.89 / 51.12 / 54.98 | 5.68 / 6.99 / 8.37 |

Case 16 took 22.46 s in the workload and 103.10 s including setup and teardown. Broker audit logs recorded 1,000 successes each for create, send, receive, delete message and delete queue. ENs registered 333, 334 and 334 primary extents respectively across the 1,000 payload streams and the PS WAL.

## 4. Recovery evidence (single host, separate job)

The [isolated P9 test](../../tests/sqs/faults.rs) used two real broker processes, three SM and three PM voters, journaled ENs and a separately hosted range. The SDK kept 20 acknowledged IDs outstanding through both broker restarts, PM quorum loss and restoration, active payload primary termination, SM quorum loss and full reopen. Both quorum outages withdrew readiness and returned service errors. The replacement PS opened at a higher epoch after isolation of the original process. A fourth EN with an empty journal read the flushed object and matched its original bytes.

The final run reconciled **91/91 workload messages**, including those 20. It also checked a delayed receive reply, stale deletion and signed requests skewed in both directions. A 40-message timer sample needed one SDK retry and measured **1,518 ms p99** from due time to client receipt, above the proposed 1 s target. That includes client-visible backlog and retry time, not just server timer execution. The companion past-receipt-TTL cold recovery test also passed. These are not three-host fault-injection results.

## 5. Reproduction

Use the [SDK prerequisites](../../tests/sqs/sdk/README.md) with a disposable, sized cluster. The first command is offline. The second uses a provisioned cluster and stops on the first failure; for independent measurements as above, execute one row per fresh cluster using the parameters printed by the preview.

```sh
cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
cargo bench --locked --bench sqs_cluster -- --matrix --confirm-sized
# One row, case 16:
cargo bench --locked --bench sqs_cluster -- --queues 1000 --clients 1 --calls 1000 --batch 1 --size 1024 --confirm-sized
```

The separate [failure job](../../tests/sqs/sdk/README.md#p9-isolated-failure-qualification) owns all its processes and must run in a loopback-only namespace. Do not inject faults into a provisioned capacity cluster.

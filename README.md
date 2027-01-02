# Lake Stream

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

A high-performance, replicated in-memory and object-storage system built in Rust, serving **multi-protocol messaging (Apache Kafka, MQTT 3.1.1/5.0, AWS SQS, native streams) and ordered distributed KV** from one shared Lake Stream extent and S3 tier.

## Motivation

Traditional message brokers and transactional KV stores rely on cloud block storage for durability, which becomes expensive at scale. Object storage (S3) is orders of magnitude cheaper per GB but has higher latency and lower IOPS. Lake Stream bridges this gap by combining a **replicated in-memory + optional local journal Extent Layer** for hot data with **S3 object storage** for cold data. Drawing architectural inspiration from [Windows Azure Storage (WAS)](https://dl.acm.org/doi/10.1145/3297858.3304053), [Alibaba Pangu 2.0](docs/papers/fast23-li-qiang_more.pdf) (FAST '23), and [Facebook Tectonic](https://www.usenix.org/conference/fast21/presentation/pan) (FAST '21), it implements both the **Stream Layer** (replicated append-only extents) and a WAS-style **Partition Layer** (range-partitioned SlateDB LSM trees over Lake Stream WALs and S3 SSTs).

## Architecture

```
                      ┌─────────────────────────────────────────────────────────────────────┐
                      │                       Lake Stream (Rust)                            │
                      │                                                                     │
  ┌──────────┐ Kafka  │   ┌────────────────────────┐   ┌──────────────┐   ┌──────────────┐  │   ┌────────┐
  │  Kafka   │───────►│   │         broker         │──►│   Stream     │   │    Extent    │  │   │        │
  │  Client  │  :9092 │   │ Kafka + MQTT + SQS +   │   │   Manager    │──►│    Node(s)   ├──┼──►│  S3    │
  └──────────┘        │   │ Mesh+partition-client+ │   │ (MySQL/Raft) │   │ (in-memory + │  │   │ (SSTs, │
  ┌──────────┐ MQTT   │   │ mandatory embedded PS  │   └──────▲───────┘   │  JournalS3)  │  │   │ extents│
  │  MQTT    │───────►│   │ (SlateDB: MQTT/SQS +   │          │           └──────▲───────┘  │   │  cold) │
  │  Client  │  :1883 │   │  route/group-payload KV)          │                  │          │   └───▲────┘
  └──────────┘        │   └───┬────────────┬───────┘──► streams + WALs ──────────┤          │       │
  ┌──────────┐ SQS    │       │            │                  │                  │          │       │
  │  SQS     │───────►│───────┘            ├──────────► Partition Manager (MySQL/Raft)      │       │
  │  Client  │  :9324 │       │            │            (:7900 general / :7901 lifecycle)   │       │
  └──────────┘        │       │            │            tables, leases, broker registry,    │       │
  ┌──────────┐ Native │       │            │            topics, bindings, ATG, groups, offs │       │
  │  Native  │───────►│───────┼────────────┴──────────────────┘ (metadata) / (data) ────────┤       │
  │  Client  │  TCP   │       │                                                             │       │
  └──────────┘        │       └───────────────────────► SlateDB SSTs & manifests ───────────┼───────┘
                      └─────────────────────────────────────────────────────────────────────┘
```

Lake Stream consists of four core process types:

- **`broker` (Unified Broker):** Single multi-protocol server exposing optional **Apache Kafka** (`:9092`), optional **MQTT 3.1.1/5.0** (`:1883`/TLS/WS/WSS), and opt-in **AWS SQS HTTPS** (`:9324`), alongside internal `BrokerMesh` (`:9093`) and a **mandatory embedded `PartitionServer`** (`:7921`). Requires **zero database credentials or drivers**—all broker authority flows through `partition-manager` RPCs while high-churn MQTT route checkpoints and large Kafka consumer group member payloads are offloaded to guarded Partition KV tables.
- **`partition-manager` (Partition Manager):** Independent WAS-style control plane (`:7900` general/bulk + `:7901` dedicated lifecycle listener, MySQL or embedded OpenRaft + RocksDB) managing ordered KV table layouts, automatic `PartitionServer` enrollment, serving grants, controlled handoffs, pre-open two-store automatic failover, load-driven range balancing, and broker metadata authority (broker registry & incarnation deaths, topic/binding/ATG catalogs, Kafka coordinator fencing, group descriptors, committed offsets, and producer ID blocks).
- **`stream-manager` (Stream Manager):** Single-leader metadata coordinator (`:9800`, MySQL or embedded OpenRaft + RocksDB) managing stream-to-extent mappings, fault-domain replica placement, seal-and-new failover, declarative node draining, and retention GC.
- **`extent-node` (Extent Node):** Dedicated Rust storage service (`:9801`) holding replicated in-memory extents, executing broadcast replication and quorum ACKs, optionally running a local `io_uring` ring-buffer journal (`StorageClass::JournalS3`), and flushing sealed extents to S3.

For the full architecture, wire protocol, crate layout, and storage internals, see [docs/design.md](docs/design.md).

## Key Highlights

### Replicated Stream Layer & Seal-and-New

- **Lock-Free Pipelined Group Commit:** Per-stream single-writer arenas with leader election and batch draining eliminate cache-line bouncing and per-stream locks across append, replicate, watermark, and read hot paths.
- **Broadcast Replication & Majority Quorum:** The Primary fans out writes to all Secondaries in parallel (`O(1)` hop latency) and ACKs on majority quorum (`Primary + RF/2 Secondaries`), tolerating minority failures and hedging tail latency (`RF=3` ACKs on the fastest secondary).
- **WAS-Style Seal-and-New:** Extents transition cleanly through **Mutable → Immutable → Flushed**; sealed extents resolve consistency backward while new extents preserve write availability forward without blocking writers.
- **Flexible Per-Stream Durability (`StorageClass`):** Choose `Memory` (ephemeral RAM), `S3` (replicated RAM + RocksDB-style v4 SST object-storage tiering), or financial-grade **`JournalS3` (`RPO = 0`)** backed by a Primary-only Linux `io_uring` `O_DIRECT` + `RWF_DSYNC` circular ring-buffer journal with proactive high-watermark tail reclamation.
- **Why Rust?** No GC stop-the-world pauses stalling replication ACKs, zero-copy `Bytes` forwarding and scatter-gather I/O, and deterministic memory-budget enforcement.

### Unified Multi-Protocol Broker (`broker`)

- **Apache Kafka (`:9092`):** Stateless Kafka wire protocol (`Produce`, `Fetch` with `< 1 ms` cross-broker wakeup, `ListOffsets`, `Metadata`, Admin + config updates, Classic Consumer Groups with PM coordinator fencing & PS-KV offloaded member payloads) with **native Primary `ExtentNode` idempotent producer deduplication** (`InitProducerId`) and **zero-decompression `RecordBatch v2` pass-through**. Verified with unmodified Apache Kafka Java SDK (`3.7`/`4.x`) and `confluent-kafka`.
- **MQTT 3.1.1 & 5.0 (`:1883`/TLS/WS/WSS):** Full QoS 0/1/2, `$`-isolated `+`/`#` wildcards, `$share` groups, `AdaptiveTrieGeneralization` (`ATG`) to bound stream density across millions of dynamic topics, bounded per-peer sequenced mesh route replication with nonce-bound `RouteProof` hydration, and retained messages, Last Wills, sessions, shared cursors, discovery indexes, and route checkpoints backed by the Partition KV layer. Verified with Eclipse Paho and `rumqttc`.
- **Zero-Bridge Kafka ↔ MQTT Routing:** Seamless bidirectional 1:1 shared topic streams (`home.room.23` ↔ `home/room/23`) plus AMQP-style multi-filter MQTT-to-Kafka exchange forwarding (`mqtt.bindings` & `mqtt.partition.key`) managed via Kafka Admin APIs or `lsctl binding`.
- **Opt-in AWS SQS (`:9324`, HTTPS):** AWS SQS `2012-11-05` compatible endpoint supporting 18 actions across **Standard**, opt-in **FIFO** (`.fifo` per-group ordering, 5-minute deduplication, `ReceiveRequestAttemptId`), and opt-in automatic **DLQ** redrive over AWS JSON 1.0 and Query/XML. Runs over a dedicated Partition KV table (default `20`) and private `JournalS3` or `S3` (`RF >= 3`) payload streams—completely isolated from Kafka and MQTT topics—with TLS, SigV4 auth, independent `/readyz/sqs` admission, and single-hop HMAC-authenticated owner-broker forwarding. Verified with unmodified Rust `aws-sdk-sqs`, Python Boto3, JS v3, Java v2, and AWS CLI v2.

### Ordered Distributed KV & Partition Layer (WAS Model)

- **Ordered Object Tables & Group-Local Atomicity:** Range-partitioned SlateDB LSM trees layered directly over private Lake Stream WAL streams and S3 SSTs/manifests, providing single-group atomic `write_batch` / CAS, monotonic revisions, TTLs, and idempotency receipts.
- **High-Throughput Embedded Engine:** Pipelined zero-linger group commit, lock-free remote-durable reads, universal linearizable `DeadGapIndex` (eliminating memtable tombstone scan amplification for delete-heavy queues), a shared host-level Foyer hybrid (RAM + optional local SSD) block cache, and zero-copy multiplexed FlatBuffers + hardware-accelerated HMAC-SHA256 RPCs.
- **Automatic Failover & Load Balancing:** Independent `PartitionManager` automates table provisioning, PS enrollment, controlled range handoffs, pre-open two-store fenced crash recovery, and load-driven range rebalancing.

See [docs/arch-comparison.md](docs/arch-comparison.md) for a detailed comparison against WAS, Alibaba Pangu 2.0, and Facebook Tectonic.

## Performance & Reliability Highlights

Representative sustained results from multi-node cloud and cluster benchmarks (`0` errors across all runs):

| Workload | Representative Result | Details |
|---|---|---|
| **Native Streams (3-node S3, 9 streams)** | **`508 MB/s`** (`RF=1`), **`470 MB/s`** (`RF=2`), **`418 MB/s`** logical / `1.25 GB/s` repl. (`RF=3`, 4 KiB) | [profiling-kafka-throughput.md](docs/testing/profiling-kafka-throughput.md) |
| **Kafka (`confluent-kafka`, 6-host VPC `RF=3` COS)** | **`476.5 MB/s`** sustained E2E (`122k rec/s`, 30 min skewed 10×10p); **`304 µs`** avg produce latency floor | [profiling-kafka-throughput.md](docs/testing/profiling-kafka-throughput.md) |
| **Distributed KV (3-host `RF=3`, 6 ranges, 1 KiB)** | **`62k put/s`** & **`165k 80/20 R/W ops/s`** (`S3`); **`13k put/s`** & **`58.7k 80/20 R/W ops/s`** (`JournalS3`) | [profiling-kv.md](docs/testing/profiling-kv.md) |
| **AWS SQS (6-server × 4-client cloud `RF=3`, TLS+SigV4, 1 KiB)** | **`68,003 msg/s`** mixed 33/67 pipeline & **`163,952 msg/s`** send-only (`S3`, 24r); **`39.6k`** / **`98.2k msg/s`** (`JournalS3`, 12r) | [profiling-sqs.md](docs/testing/profiling-sqs.md) |
| **Failover, Chaos & SQS Recovery** | **12/12** SLA failovers (`27–56 ms` RTO, `RPO=0`), **20/20** ChaosBlade scenarios (`21.6M` recs verified), **6/6** isolated SQS fault tests (`91/91` reconciled, `0` retries) | [sla.md](docs/testing/sla.md) · [chaos-testing.md](docs/testing/chaos-testing.md) · [profiling-sqs.md](docs/testing/profiling-sqs.md) |

## Quick Start

```bash
cargo build --release
```

See the **[Getting Started Guide](docs/getting-started.md)** for prerequisites, launching all cluster processes (`stream-manager`, `extent-node`, `partition-manager`, `broker`), enabling AWS SQS, `lsctl` cluster operations & graceful decommissioning, and running tests and benchmarks.

## Implementation Status

| Phase | Milestone | Status |
|---|---|---|
| 1 | Single-node lock-free extent arena, custom TCP FlatBuffers RPC, APPEND/READ/QUERY_OFFSET | Done |
| 2 | Broadcast replication, majority quorum ACK, Stream Manager HA (MySQL & OpenRaft+RocksDB), seal-and-new | Done |
| 3 | RocksDB-style v4 SST S3 flush, multipart upload, DR flush, two-stage backpressure, cold LRU reads | Done |
| 4 | Unified Broker — Kafka protocol, native `ExtentNode` idempotent producers, zero-decompression `RecordBatch v2` | Done |
| 5 | Unified Broker — MQTT 3.1.1/5.0, `ATG` stream density control, Kafka ↔ MQTT exchange forwarding | Done |
| 6 | Financial-grade local Primary `io_uring` journal (`StorageClass::JournalS3`, `RPO = 0`) & proactive tail reclamation | Done |
| 7 | Ordered Distributed KV (`PartitionManager` + embedded `PartitionServer`, `DeadGapIndex`, Foyer hybrid cache) & AWS SQS (`protocol-sqs`) | Done |
| 8 | Zero-DB Broker Metadata via `PartitionManager` (`:7901` lifecycle isolation, typed binding staging) & PS-KV offload (`mqtt_routes` Table 2, `kafka_group_payloads` Table 3) with Cargo graph isolation | Done |

## Documentation

- **Guides & Operations:** [Getting Started](docs/getting-started.md) · [Admin CLI (`lsctl`)](docs/lsctl.md) · [AWS SQS Deployment Runbook](deploy/helm/lake-stream/SQS.md)
- **Architecture & Design:** [Architecture & Design](docs/design.md) · [Wire Frame Format](docs/frame-format.md) · [WAS / Pangu / Tectonic Comparison](docs/arch-comparison.md) · [Cloud Cost Comparison](docs/cost-comparison.md)
- **Feature Design Plans:** [Broker Metadata & PS-KV Offload](docs/plan/broker-metadata.md) · [Partition Layer](docs/plan/partition-layer.md) · [Automatic PS Failover](docs/plan/automatic-ps-failover.md) · [SlateDB WAL](docs/plan/slatedb-wal.md) · [JournalS3](docs/plan/storage-class-journal-s3.md) · [Kafka Broker](docs/plan/unified-broker-kafka.md) · [MQTT Broker](docs/plan/unified-broker-mqtt.md) · [AWS SQS Protocol](docs/plan/protocol-sqs.md) · [SQS Optimizations](docs/plan/opt-sqs.md)
- **Testing & Benchmarks:** [Kafka Profiling](docs/testing/profiling-kafka-throughput.md) · [Distributed KV Profiling](docs/testing/profiling-kv.md) · [MQTT Profiling](docs/testing/profiling-mqtt.md) · [SQS Profiling](docs/testing/profiling-sqs.md) · [SLA Failover](docs/testing/sla.md) · [Chaos Testing](docs/testing/chaos-testing.md) · [Stream Density](docs/testing/stream-density.md)
- **Reference Papers:** [Windows Azure Storage](docs/papers/windows-azure-storage.pdf) · [Alibaba Pangu 2.0](docs/papers/fast23-li-qiang_more.pdf) · [Facebook Tectonic](docs/papers/fast21-pan.pdf) · [The Tail at Scale](docs/papers/TheTailAtScale.pdf)

## Contributing

Contributions are welcome! Please read [docs/design.md](docs/design.md) and [docs/getting-started.md](docs/getting-started.md#development-setup) before opening an issue or pull request, and ensure `cargo fmt`, `cargo clippy`, and `cargo test` pass.

## License

Lake Stream is licensed under the [Apache License, Version 2.0](LICENSE) (`Apache-2.0`).

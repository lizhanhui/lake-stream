# Getting Started with Lake Stream

This guide covers building, running, operating, testing, and benchmarking Lake Stream locally and against external clusters. For architectural concepts and protocol internals, see [docs/design.md](design.md).

## Prerequisites

- **Rust** 2024 edition (`1.95+`)
- **MySQL 8.0+ / OceanBase** *(optional)* — Stream Manager and Partition Manager both support embedded **OpenRaft + RocksDB** with zero external database, or MySQL / OceanBase (`metadata_backend = "mysql"`). Brokers never connect to MySQL directly.
- **S3-compatible object storage** (optional for basic local runs; required for S3 extent flush and SlateDB SSTs/manifests — AWS S3, Tencent COS, MinIO, etc.)

## Build

```bash
cargo build --release
```

## Run Cluster Processes

All server binaries accept a `--config <path>` flag to load a TOML configuration file (`broker` requires `partition.*` settings and `LAKE_PS_RPC_KEY`). Sample configs live under [`conf/`](../conf/).

```bash
# Start Stream Manager (MySQL or OpenRaft+RocksDB)
cargo run --release --bin stream-manager -- --config conf/stream-manager.toml

# Start Extent Node(s)
cargo run --release --bin extent-node -- --config conf/extent-node.toml

# Start Partition Manager (mandatory for broker; OpenRaft+RocksDB or MySQL)
cargo run --release -p partition-manager -- conf/partition-manager.toml

# Start Unified Broker (mandatory embedded PS :7921 + optional Kafka :9092 / MQTT :1883 / SQS :9324)
export LAKE_PS_RPC_KEY="$(openssl rand -hex 32)"
cargo run --release --bin broker -- --config conf/broker.toml

# Or start stream-manager / extent-node with defaults (no config file needed)
cargo run --release --bin stream-manager
cargo run --release --bin extent-node
```

### Enabling AWS SQS on `broker`

SQS is opt-in via the `[sqs]` block in [`conf/broker.toml`](../conf/broker.toml). Before admitting SQS traffic, provision a dedicated Partition Manager table (default `20`, distinct from MQTT table `1`), configure `JournalS3` or `S3` with `replication_factor >= 3`, inject TLS certificates and SigV4/receipt/pagination Secrets, run a one-time `[sqs].provision = true` sentinel setup, and gate ingress on `/readyz/sqs`. See [`deploy/helm/lake-stream/SQS.md`](../deploy/helm/lake-stream/SQS.md) for the full deployment, preflight, and qualification runbook.

## Cluster Operations (`lsctl`) & Graceful Decommissioning

`lsctl` is the cluster administration CLI for inspecting nodes/streams/extents, managing Partition Manager ranges, administering MQTT-to-Kafka bindings, and performing zero-disruption `ExtentNode` decommissioning (rolling upgrades, maintenance, or Spot VM reclaim):

```bash
# List all registered ExtentNodes (state, topology, active primaries/secondaries, sealed S3, drain safety)
lsctl --sm-addr 127.0.0.1:9800 describe extent-node

# Inspect a specific ExtentNode (by node_id or host:port), stream (by ID or name), or extent
lsctl --sm-addr 127.0.0.1:9800 describe extent-node en-1
lsctl --sm-addr 127.0.0.1:9800 describe stream my-stream
lsctl --sm-addr 127.0.0.1:9800 describe extent my-stream 1

# Declaratively isolate an ExtentNode (`--mode planned` default, or `--mode panic` for Spot reclaim / emergency);
# NodeController evacuates active streams asynchronously while `--wait` watches DescribeNode until drain-safe
lsctl --sm-addr 127.0.0.1:9800 isolate extent-node en-1 --wait --timeout 120
lsctl --sm-addr 127.0.0.1:9800 isolate extent-node en-1 --mode panic --wait --timeout 60

# Return a Draining node back to Alive without restarting (restarting with a new incarnation_id also auto-rejoins)
lsctl --sm-addr 127.0.0.1:9800 unisolate en-1

# Script-friendly JSON output (supports comma-separated failover --sm-addr or LS_SM_ADDR env var)
LS_SM_ADDR=10.0.0.1:9800,10.0.0.2:9800 lsctl -o json describe extent-node

# Inspect Partition Manager ranges and perform controlled range handoffs
lsctl --pm-addr 127.0.0.1:7900 partition status
lsctl --pm-addr 127.0.0.1:7900 partition move 2 --target <eligible-ps-id> --wait

# Manage MQTT-to-Kafka exchange bindings directly over Kafka TCP (--broker-addr / LS_BROKER_ADDR)
lsctl --broker-addr 127.0.0.1:9092 binding list iot.home
lsctl --broker-addr 127.0.0.1:9092 binding add iot.home "home/+/temperature" "garage/#" --partition-key client_id
lsctl --broker-addr 127.0.0.1:9092 binding remove iot.home "garage/#"
lsctl --broker-addr 127.0.0.1:9092 binding set iot.home "home/#"
lsctl --broker-addr 127.0.0.1:9092 binding set iot.home --clear
```

`ExtentNode` also automatically sends `IsolateNode(Panic)` on `SIGTERM` / `SIGINT` (`shutdown_isolate_timeout_secs`, default `10s`; Helm `extentNode.shutdownIsolateTimeoutSecs: 15`) and watches `DescribeNode` while its TCP listener is still serving Phase 1/2 seal RPCs from `NodeController`, then drains in-flight S3 uploads before exiting. Planned drains preserve full redundancy for `RF = 1/2` (`quorum == RF`) and allow degraded-quorum evacuation for `RF >= 3` with automatic re-expansion back to full `RF` by `StreamController` once capacity returns. See [docs/lsctl.md](lsctl.md), [docs/plan/controller.md](plan/controller.md), and [docs/plan/graceful-restart.md](plan/graceful-restart.md) for full operational details.

## Run Tests

```bash
# Unit tests across all workspace crates
cargo test --workspace --lib

# Modular Kafka, MQTT (incl. exchange forwarding), SQS, & JournalS3 durability integration tests
cargo test --test kafka
cargo test --test mqtt
cargo test --test journal_s3_durability
cargo test --locked -p protocol-sqs
cargo test --locked --features fault-injection --test sqs_interop

# Isolated multi-broker SQS SDK & fault-recovery qualification suite (TLS, SigV4, Raft SM/PM, ENs)
bash tests/sqs/sdk/run-isolated.sh

# Full test suite
cargo test
```

## Run Benchmarks

```bash
# Micro-benchmark (ExtentNodeStore::handle_frame append path)
cargo bench -p extent-node --bench store_append

# Standalone io_uring ring-buffer journal multi-wrap benchmark (O_DIRECT + RWF_DSYNC)
cargo bench -p journal --bench journal_uring

# Journal durable IOPS vs fio baseline at matched io-depth and block-size
cargo bench -p journal --bench journal_fio
# Sweep io-depth (1..64) x block-size (8KiB..128KiB) comparison matrix
BENCH_MATRIX=1 cargo bench -p journal --bench journal_fio

# Loopback RF=2 pipeline benchmark (configurable payload & duration)
BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=30 cargo bench --bench pipeline_append

# External cluster single-stream S3 benchmark
STREAM_MANAGER_ADDR=127.0.0.1:9800 BENCH_PAYLOAD_BYTES=4096 BENCH_DURATION_SECS=60 \
  cargo bench --bench pipeline_append_cluster

# External cluster multi-stream S3 benchmark (optional BENCH_PRIMARY_FILTER for distributed clients)
STREAM_MANAGER_ADDR=127.0.0.1:9800 BENCH_STREAMS=8 BENCH_WRITERS=2 BENCH_PIPELINE=16 \
  BENCH_PAYLOAD_BYTES=4096 BENCH_DURATION_SECS=60 cargo bench --bench concurrent_multi_stream_cluster

# External cluster Kafka single-partition produce/consume/E2E benchmark (confluent-kafka)
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 BENCH_RF=3 BENCH_MODE=both BENCH_BATCH_BYTES=16384 \
  BENCH_COMPRESSION=lz4 BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=60 cargo bench --bench kafka_cluster

# Self-contained distributed Broker KV benchmark (zero MySQL; JournalS3 default or KV_BENCH_STORAGE_CLASS=s3)
cargo bench --locked --bench distributed_kv
KV_BENCH_STORAGE_CLASS=s3 KV_BENCH_RF=2 KV_BENCH_CONCURRENCY=64 KV_BENCH_OPS=12800 \
  cargo bench --locked --bench distributed_kv

# SQS SDK capacity matrix dry-run & external cluster Rust aws-sdk-sqs benchmark
cargo bench --locked --bench sqs_cluster -- --matrix --dry-run
cargo build --release --example sqs_cluster_bench
```

See [`docs/testing/`](testing/) for benchmark methodology, cluster configurations, and reproduction instructions.

## Development Setup

1. Clone the repository:
   ```bash
   git clone https://github.com/lizhanhui/lake-stream.git
   cd lake-stream
   ```

2. Build and run tests:
   ```bash
   cargo build && cargo test
   ```

3. Format and lint:
   ```bash
   cargo fmt && cargo clippy
   ```

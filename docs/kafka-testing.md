# Kafka Community Tests

## Goal

Validate `components/protocol-kafka` and `lake-broker` the way the MQTT suite validates `protocol-mqtt`: third-party clients against an in-process cluster, `#[ignore]` so default `cargo test` stays free of Java and Python, and a separate `kafka-interop` GitHub Actions job.

The suite follows the four layers in the Kafka / Redpanda testing comparison, adapted to a Kafka-compatible broker:

| Layer | What this suite takes from Kafka / Redpanda | What lands in tree |
|---|---|---|
| Wire protocol and API compatibility | Kafka JUnit client suites; Redpanda's upstream ducktape plus multi-language clients | Stock `kafka-clients` `3.7.1`, `4.3.1`, and `4.4.0`, plus a curated `kafkatest` client subset |
| Cluster and fault injection | `kafkatest` via Ducktape; Redpanda's in-house chaos | In-process broker stop and primary extent-node stop under the Java producer. Jepsen and Trogdor stay out |
| Concurrency and race conditions | Kafka's thread-level stress; Redpanda's seeded deterministic simulation | A seeded raw-protocol schedule with offset and group invariants. The broker stays multi-threaded Tokio; this is not a simulation runtime |
| Configuration and state space | Parameterized JUnit / Ducktape matrices; Redpanda's invariant validators | `acks` × compression × timestamp type × replication factor, checked against the same offset invariants. Z3 stays out |

Transactions (`AddPartitionsToTxn` / `EndTxn`), SASL / TLS, log compaction (`cleanup.policy=compact`), KIP-848 consumer groups, and controller / ISR behavior stay non-goals, as in [plan/unified-broker-kafka.md](plan/unified-broker-kafka.md). The new suites must not require them.

Upstream `kafkatest` classes construct `KafkaService` (KRaft or ZooKeeper, log dirs, ISR). They cannot be executed unmodified. The ducktape work imports upstream client services and shell tools and points them at `lake-broker`, the same way Redpanda reuses `VerifiableProducer` and `ConsoleConsumer`.

## Architecture Overview

```mermaid
flowchart TB
    subgraph ci [GitHub Actions: kafka-interop job]
        CargoCmd["cargo test --locked --test kafka_interop -- --ignored --nocapture"]
    end

    subgraph rustHarness [tests/kafka_interop.rs]
        Cluster["In-process cluster (StreamManager + ExtentNodes + lake-broker)"]
        JavaSmoke["java_kafka_clients_smoke"]
        Matrix["config_matrix_acks_codec_timestamp_rf"]
        Faults["java_client_broker_stop_and_primary_extent_kill"]
        Mbt["seeded_offset_and_group_invariants"]
        Duck["ducktape_produce_consume_groups_and_admin"]
    end

    subgraph runners [tests/kafka_interop/]
        JavaRun["java/ (kafka-clients 3.7.1, 4.3.1, 4.4.0)"]
        DuckRun["run_ducktape.py"]
        MbtMod["mbt/ (SplitMix64 schedule + raw kafka-protocol client)"]
    end

    subgraph upstream [pinned Apache Kafka 3.7.1]
        Py["kafkatest python services"]
        VProd["bin/kafka-verifiable-producer.sh and kafka-verifiable-consumer.sh"]
        Topics["bin/kafka-topics.sh"]
    end

    CargoCmd --> rustHarness
    JavaSmoke --> JavaRun
    Duck --> DuckRun
    Mbt --> MbtMod
    JavaRun -->|"TCP Kafka"| Cluster
    Matrix -->|"confluent-kafka"| Cluster
    Faults -->|"kafka-clients 4.4.0"| Cluster
    MbtMod -->|"raw Produce / Fetch / group RPCs"| Cluster
    DuckRun --> Py
    Py --> VProd
    Py --> Topics
    VProd -->|"TCP Kafka"| Cluster
    Topics -->|"TCP Kafka"| Cluster
```

## Phase 1: Ignored Harness (`tests/kafka_interop.rs`)

Add `tests/kafka_interop.rs` with `#[ignore]` + `#[serial]`. Copy cluster startup from `TestCluster::start` in [tests/kafka/helpers.rs](../tests/kafka/helpers.rs): ephemeral ports, `default_storage_class = 1` (Memory), two `ExtentNode`s, MySQL via [tests/support/mod.rs](../tests/support/mod.rs). Leave the existing `tests/kafka` binary alone; integration targets cannot share a `tests/` module.

The harness takes `configure: Fn(&mut BrokerConfig)` so the matrix can set `default_replication_factor` and the fault test can `take()` a broker the way [tests/kafka/idempotent_producer.rs](../tests/kafka/idempotent_producer.rs) already does. Expose `bootstrap_servers()` and `stop_broker(idx)`.

Five ignored tests:

- `java_kafka_clients_smoke`
- `ducktape_produce_consume_groups_and_admin`
- `config_matrix_acks_codec_timestamp_rf`
- `java_client_broker_stop_and_primary_extent_kill`
- `seeded_offset_and_group_invariants`

## Phase 2: Wire Protocol — Java `kafka-clients`

Check the Java SDK claim (`3.7.1`, `4.3.1`, `4.4.0`) into the tree. Today those runs are described in [plan/kafka-idempotent-producer.md](plan/kafka-idempotent-producer.md) and are not in the repository.

One source file under `tests/kafka_interop/java`, compiled three times against Maven Central `org.apache.kafka:kafka-clients`. Stick to the 3.7 API so the same file builds on all three jars.

Each run uses default producer settings (`enable.idempotence=true`, `acks=all`) plus serializers and `bootstrap.servers` only. Set `group.protocol=classic` so a 4.x default cannot slide into KIP-848.

Assert, per version:

- `AdminClient` create (2 partitions), list, describe, delete
- produce then consume from earliest: count, order, keys, and values, across `none`, `gzip`, `snappy`, `lz4`, `zstd`
- two consumers in one group on that 2-partition topic: every record delivered once, then a restart from the committed offset does not replay

`ApiVersions` already caps Produce at v12 (`components/protocol-kafka/src/envelope.rs`), so 4.x clients should negotiate that. A failure inside a supported API is a broker bug in `protocol-kafka` or `broker-core`. A failure that requires an unsupported API is fixed by pinning the client to the advertised range and recording why. Transactions and compaction stay unimplemented.

## Phase 3: Curated Ducktape Subset

Pin Apache Kafka **3.7.1**:

- the binary tarball, for `bin/kafka-verifiable-producer.sh`, `bin/kafka-verifiable-consumer.sh`, and `bin/kafka-topics.sh`
- a sparse checkout of `tests/`, for the `kafkatest` Python services

Record the tag in `tests/kafka_interop/upstream.txt`. Do not submodule the Kafka repository.

Our scenarios live in `tests/kafka_ducktape/` and import:

- `kafkatest.services.verifiable_producer.VerifiableProducer`
- `kafkatest.services.verifiable_consumer.VerifiableConsumer`
- `kafkatest.services.console_consumer.ConsoleConsumer` only if the verifiable pair is not enough

`LakeStreamService` is a ducktape `Service` whose `start_node` / `stop_node` are no-ops. The Rust harness owns the cluster and passes `LAKE_STREAM_BOOTSTRAP`. Implement only the `self.kafka.*` methods the pinned service `start_cmd` actually calls (`bootstrap_servers`, node list, security config). Read those files at the 3.7.1 tag before writing the adapter.

Scenarios, `--max-messages` around 200:

- produce then consume, `none` and `gzip`: acked count equals consumed count, offsets contiguous
- two `VerifiableConsumer`s, one `group.id`, 2 partitions: the union of consumed offsets equals the acked set, with no duplicates
- `kafka-topics.sh --bootstrap-server`: create, list, describe, delete
- `cleanup.policy=compact` must fail. The broker already returns `INVALID_CONFIG` from [components/protocol-kafka/src/handlers/admin.rs](../components/protocol-kafka/src/handlers/admin.rs)

Left out of the runner, with a comment naming each one: transactions, compaction success paths, SASL / TLS, quotas, ACLs, KRaft / ISR / leader election, replica reassignment, `DeleteRecords`, Connect, MirrorMaker, Streams, Trogdor.

Ducktape's `LocalhostCluster` shells out over SSH. The CI job enables passwordless loopback SSH. The Rust test starts the cluster, then runs `python3 tests/kafka_interop/run_ducktape.py` the same way [tests/mqtt_interop.rs](../tests/mqtt_interop.rs) spawns Paho.

## Phase 4: Configuration Matrix

One in-process cluster per replication factor in `{1, 2}`. RF=3 stays covered by [tests/replication.rs](../tests/replication.rs) and [chaos-testing.md](chaos-testing.md). On each cluster, `confluent-kafka` (already a workspace dependency) crosses:

- `acks` in `{0, 1, all}`
- compression in `{none, gzip, snappy, lz4, zstd}`
- `message.timestamp.type` in `{CreateTime, LogAppendTime}`

Idempotence stays on when `acks != 0`. `acks=0` forces `enable.idempotence=false`, which is Kafka's own client rule. `CreateTime` timestamps round-trip. `LogAppendTime` timestamps are server-assigned and monotonic. Every acked record is readable with no gaps. For `acks=0`, the test asserts the records become readable after a flush.

## Phase 5: Faults under the Java Client

`kafka-clients` `4.4.0` is enough here; Phase 2 already runs the other jars.

- Two brokers. The producer `bootstrap.servers` lists both. Leave `retries` and `delivery.timeout.ms` at client defaults, and raise `delivery.timeout.ms` only when the test cluster's 3s broker TTL is tighter than the client timeout. Produce in a loop, `stop()` broker 0, and require the producer to finish with no duplicate values.
- RF=2. Identify the primary extent node from Stream Manager metadata, `stop()` it mid-produce, and require the producer to finish and the consumer to see each acked value once.

## Phase 6: Seeded Offset and Group Invariants

Rust only, raw `kafka-protocol` client, same idea as [tests/mqtt_interop/mbt/model.rs](../tests/mqtt_interop/mbt/model.rs). Copy the small `SplitMix64` into `tests/kafka_interop/mbt/` instead of refactoring the MQTT suite. Override with `KAFKA_MBT_SEED`. Fixed 32 steps, one partition, one classic group. The schedule is reproducible; the broker stays multi-threaded Tokio.

Steps choose among: produce, duplicate replay of the same producer id / epoch / sequence, fetch a slice, `ListOffsets` earliest and latest, join / heartbeat / commit / fetch offsets, stop the non-owner broker and keep going.

After each step:

- fetch bytes match the model
- offsets are contiguous
- a duplicate batch returns the original base offset and does not append
- latest offset equals the model length
- committed offsets round-trip
- group generation does not go backwards

Print the seed on failure.

## Phase 7: CI

Add a `kafka-interop` job to [.github/workflows/rust.yml](../.github/workflows/rust.yml), timeout 30 minutes:

- MySQL 8.4, database `lake_stream`
- Temurin 17 and Maven
- `pip install ducktape`
- Kafka `3.7.1` binary tarball and a sparse `tests/` checkout
- passwordless loopback SSH for ducktape's `LocalhostCluster`

Memory storage, so this job does not start Silo and does not set MinIO credentials.

```bash
cargo test --locked --test kafka_interop -- --ignored --nocapture
```

When a curated scenario fails on a supported API, fix the broker in the same change. When it fails because the client asked for a non-goal, constrain the client or add the scenario to the skip list in `run_ducktape.py`. Keep assertions that already describe supported behavior.

After the job is green, point the Java SDK sentence in [README.md](../README.md) and section 5 of [plan/unified-broker-kafka.md](plan/unified-broker-kafka.md) at this job.

## Implementation Checklist

- [ ] Add `tests/kafka_interop.rs` (`#[ignore]`, `#[serial]`, Memory storage, `bootstrap_servers`, `stop_broker`).
- [ ] Add `tests/kafka_interop/java` and run `kafka-clients` `3.7.1`, `4.3.1`, and `4.4.0` (admin, five codecs, classic consumer group) from `java_kafka_clients_smoke`.
- [ ] Pin Kafka `3.7.1` in `tests/kafka_interop/upstream.txt`. Add `LakeStreamService` and ducktape tests for produce/consume, consumer groups, and `kafka-topics.sh` admin, including a `cleanup.policy=compact` rejection.
- [ ] Add `config_matrix_acks_codec_timestamp_rf` (`acks` × codec × timestamp type × RF `{1, 2}`) on `confluent-kafka`.
- [ ] Add `java_client_broker_stop_and_primary_extent_kill` with `kafka-clients` `4.4.0`.
- [ ] Add `seeded_offset_and_group_invariants` (`KAFKA_MBT_SEED`, 32 steps, raw protocol client).
- [ ] Add the `kafka-interop` job to `.github/workflows/rust.yml` and point the README Java SDK claim at it.

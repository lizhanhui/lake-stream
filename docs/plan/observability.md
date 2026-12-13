# RocksDB-Style Metrics and Opt-In Tracing

## Status

Lake Stream already exports lock-free tickers (`AtomicU64`) from ExtentNode and a Prometheus scrape from lake-broker. Two hot-path costs remain:

- lake-broker records every Kafka request latency under two global `Mutex<HashMap>`s and `std::time::Instant`.
- `fastrace` is compiled in with the `enable` feature even when no reporter is configured, and the Kafka `TraceLayer` allocates a root span on every request.

This plan follows RocksDB's `Statistics` design: always-compiled metrics gated by a runtime level, per-core relaxed atomics, and tracing compiled out unless a Cargo feature is on.

## Architecture

- **Hot-path metrics**: fixed-size, cache-line-aligned per-core atomic log-bucket histograms and counters. No mutex, no heap allocation, and no `HashMap` lookup on append or produce. Memory is `O(cores)`, independent of stream count.
- **Cold-path slow-request tracker**: only when a sample exceeds a threshold (default 1 ms), record `(stream_id, epoch, phase, duration_us, timestamp_ms)` in a fixed ring plus an atomic counter.
- **Tracing**: Cargo feature `tracing` (default off) forwards `fastrace/enable`. With the feature off, spans and `#[fastrace::trace]` compile to nothing.

```mermaid
flowchart LR
    subgraph hot [Hot Path]
        Req[Produce or Append] --> Level{StatsLevel at least Standard}
        Level -->|No| FastEnd[Return]
        Level -->|Yes| CoreIdx[Core-local shard]
        CoreIdx --> Bucket[Relaxed atomic bucket]
        Bucket --> SlowCheck{duration above threshold}
        SlowCheck -->|No| FastEnd
        SlowCheck -->|Yes| SlowRing[Slow-event ring]
    end
    subgraph scrape [Scrape]
        Prom[GET /metrics] --> Merge[Merge core shards]
        Prom --> SlowRead[Export slow events]
    end
```

## 1. Shared stats engine

`components/common/src/stats.rs`, exported from `components/common/src/lib.rs`.

- `StatsLevel` in an `AtomicU8`: `DisableAll`, `TickersOnly`, `Standard` (default), `Detailed`.
- `LogHistogram`: ~100 log buckets from 1 µs to 60 s, O(1) index via `leading_zeros`. `add` uses relaxed `fetch_add` / `fetch_min` / `fetch_max`. Scrape merges shards and emits Prometheus `_bucket`, `_sum`, `_count`, `_max`.
- `CoreLocal<T>`: power-of-two cache-line-aligned shards. Each thread picks a shard once and stores it in thread-local storage.
- `SlowEventTracker`: capacity-64 ring behind a mutex taken only when `duration_us >= slow_threshold_us` (default 1000). Lock-free `slow_total`.

## 2. ExtentNode

Replace the per-stream `Mutex<Histogram>` prototype with the shared per-core engine.

Histograms on `ExtentNodeMetrics`:

- `PrimaryAppendLocal`: arrival until local commit.
- `PrimaryAppendQuorum`: `PendingAck.created_at` until the quorum ack is sent.
- `PrimaryAppendE2e`: arrival until the quorum ack, via `received_at` on `PendingAck`.
- `SecondaryForward`: secondary write latency, `Detailed` only.

Record on every primary append entry point: `store/append.rs`, `raw_batch.rs`, `split_batch.rs`, `append_batch_inner.rs`, `drain.rs`, and quorum completion in `ack_queue/consumer.rs`.

Config on `ExtentNodeConfig`: `stats_level` (default `"standard"`) and `slow_append_threshold_us` (default 1000).

Prometheus: `en_primary_append_duration_us{phase="local|quorum|e2e"}` and `en_primary_append_slow_total`. `GET /debug/slow` returns recent slow events.

Remove `hdrhistogram` from the extent-node crate. Keep it as a workspace/dev dependency for benches.

## 3. Lake-broker

Remove the two `Mutex<HashMap>`s in `BrokerMetrics::record_kafka_request`.

- Fixed `KafkaApiKind` covering `SUPPORTED_APIS` plus `Unknown`.
- `CoreLocal<[LogHistogram; KafkaApiKind::COUNT]>` for latency.
- Success counts (`error_code == 0`) stay lock-free. Non-zero error codes use a cold-path map.
- `fastant::Instant` in the Kafka metrics middleware. Skip timing when `stats_level` is below `Standard`.
- `SlowEventTracker` for slow Produce and Fetch.
- `BrokerConfig`: `stats_level` and `slow_request_threshold_us`.

## 4. Opt-in tracing

Default workspace build does not enable `fastrace/enable`.

- Root feature `tracing` turns on `fastrace/enable` and the same feature on `extent-node`, `broker-core`, `protocol-kafka`, `server`, and `stream-manager`.
- `logforth` fastrace appenders are enabled only with that feature, so they do not pull `fastrace/enable` into the default build.
- `src/telemetry.rs`: OTLP and console reporters compile only with `tracing`. `init_tracing` / `shutdown_telemetry` are no-ops otherwise.
- Kafka `TraceLayer` is a pass-through without the feature. With the feature, spans are created only when a reporter is installed and the request is sampled (1/1024), matching the extent-node RPC sampler.
- Extent-node RPC span creation in `server/handler.rs` compiles out without the feature.

## 5. Verification

- Unit tests for bucket mapping, percentile merge, `StatsLevel` short-circuit, slow-ring wrap, and Prometheus text for both extent-node and broker histograms.
- `cargo test --workspace --lib` with tracing off, `cargo check --workspace --features tracing`, and `cargo clippy --workspace --all-targets -- -D warnings`.
- `store_append` bench: `DisableAll` vs `Standard` should not regress throughput.
- Cloud Memory cluster: idle one-in-flight `kafka_cluster`, then `/metrics` and `/debug/slow`, to see whether the 5–12 ms max is `local`, `quorum`, or the broker handler.

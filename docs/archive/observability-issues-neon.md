# Review: RocksDB-Style Observability & Opt-In Tracing (`feat/observability`, Neon Audit)

Commit reviewed (`90ccfca772be66da15ab6537190af315cd441bce..HEAD` on `feat/observability`):

- `186d8a8a74da9071109fb60692ff951566984d3a` — `feat(observability): add RocksDB-style metrics and opt-in tracing`

Scope: `docs/plan/observability.md` compliance across `common::stats`, `extent-node`, `broker-core`, `protocol-kafka`, `server`, `stream-manager`, `src/telemetry.rs`, `Cargo.toml`, and `benches/`.

## Plan Compliance Summary

`docs/plan/observability.md` is substantially implemented:

- Shared per-core lock-free stats engine (`StatsLevel`, `CoreLocal`, 101-bucket `LogHistogram`, capacity-64 `SlowEventTracker`) lives in `components/common/src/stats.rs` and is exported from `components/common/src/lib.rs`.
- `ExtentNode` wires `PrimaryAppendLocal`, `PrimaryAppendQuorum`, `PrimaryAppendE2e`, and `Detailed`-gated `SecondaryForward` across all primary append paths, `store/forward.rs`, and `ack_queue/consumer.rs`, with `stats_level` / `slow_append_threshold_us` on `ExtentNodeConfig` and `GET /debug/slow` on the metrics HTTP server. `hdrhistogram` is not a dependency of `extent-node`.
- `BrokerMetrics` eliminates both hot-path `Mutex<HashMap>`s in `record_kafka_request`, indexing per-core histograms and success counters by `KafkaApiKind` (matching all 20 `SUPPORTED_APIS` + `Unknown`), timing with `fastant::Instant` gated on `Standard`, and exposing `/debug/slow` + `BrokerConfig` fields.
- Default builds exclude `fastrace/enable` and `logforth/*-fastrace` (verified via `cargo tree --workspace -e features -i fastrace`). Root `--features tracing` forwards `fastrace/enable` to all five sub-crates, and both Kafka `TraceLayer` and `server/handler.rs` compile out span construction without the feature and gate on `tracing_active()` + 1/1024 sampling with the feature.

---

## Summary of Issues

| ID | Severity | Status | Area | Title |
|----|----------|--------|------|-------|
| OBS-001 | High | Fixed | `common::stats`, `extent-node`, `broker-core` | Interleaved `_max` series breaks Prometheus / OpenMetrics metric family grouping |
| OBS-002 | Medium | Fixed | `common::stats` | Potential panic in `LogHistogramSnapshot::percentile` under concurrent first-sample race |
| OBS-003 | Medium | Fixed | `extent-node`, `broker-core`, `protocol-kafka` | `StatsLevel::DisableAll` does not disable hot-path tickers on `ExtentNode` and misses some `lake-broker` hot-path counters |
| OBS-004 | Medium | Fixed | `extent-node` (`metrics/append_hist`) | `en_primary_append_slow_total` counts `SecondaryForward` events and double/triple-counts slow primary appends |
| OBS-005 | Low | Fixed | `protocol-kafka`, `broker-core` | Synthetic `0 us` samples can pollute `BrokerMetrics` latency histograms |
| OBS-006 | Low | Fixed | `extent-node` (`store/append`, `store/forward`) | Minor timing inconsistencies on duplicate append branches and `handle_forward_batch_frame` |
| OBS-007 | Nit | Fixed | `extent-node` (`stream.rs`) | Misplaced doc comment on `set_latency_stats` / `set_recovery_store` |

---

## OBS-001 — Interleaved `_max` series breaks Prometheus / OpenMetrics metric family grouping

**Severity:** High (strict Prometheus / OpenMetrics scrapers reject non-contiguous metric families)

**Locations:**

- `components/common/src/stats.rs:405-431` — `LogHistogramSnapshot::write_prometheus`
- `components/extent-node/src/metrics/append_hist.rs:150-165` — `EnLatencyStats::write_prometheus`
- `components/broker-core/src/metrics.rs:371-382` — `BrokerMetrics::render_prometheus`

### Root cause

`LogHistogramSnapshot::write_prometheus` appends `{metric_name}_max` immediately after `{metric_name}_bucket`, `{metric_name}_sum`, and `{metric_name}_count`. Both `EnLatencyStats::write_prometheus` and `BrokerMetrics::render_prometheus` call it in a loop over label sets (`phase="local|quorum|e2e"` or `api="..."`) under a single `# TYPE {metric_name} histogram` header. Because `_max` is a separate metric family from a Prometheus histogram, looping interleaves `{metric_name}` and `{metric_name}_max` lines and leaves `{metric_name}_max` untyped.

### Fix

Split histogram and max emission (`write_prometheus_histogram` for `_bucket`/`_sum`/`_count`, and `write_prometheus_max` for `_max`). Emit all histogram label sets contiguously under `# TYPE <name> histogram`, followed by a separate `# TYPE <name>_max gauge` block containing all `_max` label sets.

---

## OBS-002 — Potential panic in `LogHistogramSnapshot::percentile` under concurrent first-sample race

**Severity:** Medium (scrape-time panic if `percentile()` observes `count > 0` before `min_us`/`max_us` update)

**Locations:**

- `components/common/src/stats.rs:281-289` — `LogHistogram::add`
- `components/common/src/stats.rs:356-376` — `LogHistogramSnapshot::percentile`

### Root cause

`LogHistogram::add` increments `count` before updating `min_us` and `max_us` with `Ordering::Relaxed`. If `merge_into` reads a shard's first sample after `count` becomes `1` but before `min_us`/`max_us` are stored, the snapshot retains `min_us == u64::MAX` and `max_us == 0`. `LogHistogramSnapshot::percentile` then executes `est.clamp(self.min_us as f64, self.max_us as f64)`, which panics in `f64::clamp` when `min > max`.

### Fix

Update `buckets`, `sum_us`, `min_us`, and `max_us` before incrementing `count` in `LogHistogram::add`, and guard `percentile()` against `self.min_us > self.max_us` so relaxed-ordering inversions can never panic.

---

## OBS-003 — `StatsLevel::DisableAll` does not disable hot-path tickers on `ExtentNode` and misses some `lake-broker` hot-path counters

**Severity:** Medium (`DisableAll` is functionally identical to `TickersOnly` on `ExtentNode`)

**Locations:**

- `components/common/src/stats.rs:28-31` — `StatsLevel::DisableAll`
- `components/extent-node/src/metrics.rs`, `components/extent-node/src/metrics/append_hist.rs`
- `components/extent-node/src/store/append.rs`, `append_batch_inner.rs`, `drain.rs`, `raw_batch.rs`, `split_batch.rs`, `forward.rs`, `read.rs`
- `components/broker-core/src/storage.rs`
- `components/protocol-kafka/src/handlers/produce.rs`, `fetch.rs`, `init_producer_id.rs`, `server.rs`

### Root cause

`StatsLevel::DisableAll` is defined to disable all hot-path counters, timers, histograms, and slow-event tracking, whereas `TickersOnly` keeps lock-free counters enabled. On `ExtentNode`, `EnLatencyStats` does not expose `tickers_enabled()` and none of the hot-path counters (`primary_appends_total`, `primary_append_bytes_total`, `secondary_appends_total`, `secondary_append_bytes_total`, `reads_memory_total`, `reads_s3_total`, `read_bytes_total`, `idempotent_duplicates_total`) check `StatsLevel`. On `lake-broker`, `MetricsLayer` and `record_kafka_request` gate on `tickers_enabled()`, but handler/storage hot-path counters (`produce_requests_total`, `produce_batches_total`, `produce_bytes_total`, `fetch_requests_total`, `fetch_bytes_total`, `fetch_long_poll_wakeups_total`, `extent_cache_hits_total`, `extent_cache_misses_total`, `init_producer_id_total`) and `server.rs` decode/protocol error counters increment unconditionally.

### Fix

Expose `tickers_enabled()` on `EnLatencyStats` and add `#[inline]` gated ticker helpers on `ExtentNodeMetrics` and `BrokerMetrics`, leaving operational gauges (`active_connections`, `mqtt_active_connections`, `s3_flushes_in_flight`) unconditional.

---

## OBS-004 — `en_primary_append_slow_total` counts `SecondaryForward` events and double/triple-counts slow primary appends

**Severity:** Medium (distorts slow-append counts and cuts effective `/debug/slow` ring capacity in half)

**Locations:**

- `components/extent-node/src/metrics/append_hist.rs:97-109, 167-176` — `EnLatencyStats::record`, `EnLatencyStats::write_prometheus`
- `components/extent-node/src/ack_queue/consumer.rs:141-156`
- `components/extent-node/src/store/append.rs`, `append_batch_inner.rs`, `drain.rs`, `raw_batch.rs`, `split_batch.rs`

### Root cause

1. When `stats_level = "detailed"`, slow `SecondaryForward` writes call `self.slow.maybe_record(...)` on the same `SlowEventTracker` exported as `en_primary_append_slow_total`.
2. A single slow standalone append calls `record()` for both `PrimaryAppendLocal` and `PrimaryAppendE2e` with the same `elapsed`, recording two identical slow events. Similarly, a replicated append with slow quorum wait (>1 ms) triggers `maybe_record` for both `PrimaryAppendQuorum` and `PrimaryAppendE2e`.

### Fix

Separate `secondary_slow: SlowEventTracker` for `SecondaryForward` (exported as `en_secondary_forward_slow_total` when non-zero and rendered in `/debug/slow` when non-empty). Add `record_standalone` (records both `local` and `e2e` histograms, checks slow tracker once with phase `"e2e"`) and `record_quorum_completion` (records both `quorum` and `e2e` histograms, records `"quorum"` if quorum alone is slow, else `"e2e"` if combined e2e is slow).

---

## OBS-005 — Synthetic `0 us` samples can pollute `BrokerMetrics` latency histograms

**Severity:** Low (corrupts `min_us` and adds bogus `0 us` samples)

**Locations:**

- `components/protocol-kafka/src/middleware/metrics.rs:75-81` — `MetricsFuture::poll`
- `components/protocol-kafka/src/server.rs:250-254` — unsupported version decode error path
- `components/broker-core/src/metrics.rs:183-209` — `BrokerMetrics::record_kafka_request`

### Root cause

When `started` is `None` (e.g., `stats_level` was raised from `TickersOnly` to `Standard` while a request was in flight), `MetricsFuture::poll` synthesizes `Duration::ZERO` and passes it to `record_kafka_request`, which records a `0 us` sample. `protocol-kafka/src/server.rs:250` similarly passes `Duration::ZERO` on `UnsupportedVersion` errors.

### Fix

Change `BrokerMetrics::record_kafka_request` to accept `duration: Option<Duration>`. Pass `this.started.map(|s| s.elapsed())` from `MetricsFuture` and `None` from `server.rs:250`. Only record into `latency_by_api` and `slow` when `duration` is `Some`.

---

## OBS-006 — Minor timing inconsistencies on duplicate append branches and `handle_forward_batch_frame`

**Severity:** Low (inconsistent metrics coverage and avoidable clock reads)

**Locations:**

- `components/extent-node/src/store/append.rs:639-689`
- `components/extent-node/src/store/append/raw_batch.rs:231-286`
- `components/extent-node/src/store/append/split_batch.rs:167-224`
- `components/extent-node/src/store/append/drain.rs:725-772`
- `components/extent-node/src/store/forward.rs:588-605`

### Root cause

1. Already-quorum idempotent duplicate branches record `PrimaryAppendLocal`/`PrimaryAppendE2e` in `append_batch_inner.rs:450-464`, but omit recording in `append.rs`, `raw_batch.rs`, `split_batch.rs`, and `drain.rs`.
2. Non-quorum idempotent duplicate branches in `append.rs`, `raw_batch.rs`, `split_batch.rs`, and `drain.rs` call `Instant::now()` twice (`created_at: Instant::now()` then `rx_at.elapsed()`) instead of reusing a single `let now = Instant::now()`.
3. `handle_forward_batch_frame` reads `fastant::Instant::now()` before checking `is_epoch_sealed` / `forwarding_quarantined`, unlike `handle_forward` and `handle_forward_batch`.

### Fix

Align all duplicate branches with `append_batch_inner.rs` (record via `record_standalone` on already-quorum duplicates; reuse one `Instant::now()` on non-quorum duplicates) and move `started` in `handle_forward_batch_frame` after the early-return checks.

---

## OBS-007 — Misplaced doc comment on `set_latency_stats` / `set_recovery_store`

**Severity:** Nit

**Location:**

- `components/extent-node/src/stream.rs:481-489`

### Root cause

`set_latency_stats` was inserted between `set_recovery_store`'s doc comment and its signature.

### Fix

Move `set_recovery_store`'s doc comment back onto `set_recovery_store`.

//! Lock-free, per-core performance statistics modeled on RocksDB's `Statistics`.
//!
//! Design principles:
//! - **Runtime level gating ([`StatsLevel`])**: a single relaxed atomic load skips timers
//!   and histograms when disabled, without requiring rebuilds.
//! - **Cache-line-isolated shards ([`CoreLocal`])**: each thread updates its own aligned
//!   shard (`#[repr(align(64))]`) with relaxed atomics — zero mutexes, zero heap allocations,
//!   and zero cross-core cache-line bouncing on the hot path.
//! - **Fixed O(1) logarithmic histogram ([`LogHistogram`])**: 2-bit sub-octave buckets
//!   covering `0 us .. 67.1 s` via a single `leading_zeros()` calculation, merged lazily at
//!   Prometheus scrape time.
//! - **Cold-path slow-request attribution ([`SlowEventTracker`])**: only samples exceeding a
//!   configurable threshold (default `1_000 us`) enter a bounded ring buffer with exact
//!   `(stream_id, epoch, phase, duration_us)` context.

use std::cell::Cell;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

/// Runtime statistics collection granularity (modeled on RocksDB's `StatsLevel`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
#[repr(u8)]
pub enum StatsLevel {
    /// Disable all hot-path counters, timers, histograms, and slow-event tracking.
    DisableAll = 0,
    /// Record lock-free counters only; skip clock reads, histograms, and slow tracking.
    TickersOnly = 1,
    /// Record counters, primary hot-path latency histograms, and cold-path slow events.
    #[default]
    Standard = 2,
    /// Also record finer internal phase timers (e.g., secondary forward write latency).
    Detailed = 3,
}

impl StatsLevel {
    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::DisableAll,
            1 => Self::TickersOnly,
            2 => Self::Standard,
            _ => Self::Detailed,
        }
    }

    /// Parse a human-friendly configuration string, falling back to [`Self::Standard`].
    pub fn from_str_lossy(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disable" | "disable_all" | "disabled" | "none" | "off" | "0" => Self::DisableAll,
            "tickers" | "tickers_only" | "counters" | "1" => Self::TickersOnly,
            "standard" | "default" | "2" | "" => Self::Standard,
            "detailed" | "all" | "debug" | "3" => Self::Detailed,
            _ => Self::Standard,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DisableAll => "disable_all",
            Self::TickersOnly => "tickers_only",
            Self::Standard => "standard",
            Self::Detailed => "detailed",
        }
    }
}

/// Lock-free runtime [`StatsLevel`] cell checked on hot paths via a single relaxed load.
pub struct AtomicStatsLevel {
    level: AtomicU8,
}

impl Default for AtomicStatsLevel {
    fn default() -> Self {
        Self::new(StatsLevel::Standard)
    }
}

impl AtomicStatsLevel {
    pub const fn new(level: StatsLevel) -> Self {
        Self {
            level: AtomicU8::new(level as u8),
        }
    }

    #[inline]
    pub fn load(&self) -> StatsLevel {
        StatsLevel::from_u8(self.level.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn set(&self, level: StatsLevel) {
        self.level.store(level as u8, Ordering::Relaxed);
    }

    #[inline]
    pub fn tickers_enabled(&self) -> bool {
        self.level.load(Ordering::Relaxed) >= StatsLevel::TickersOnly as u8
    }

    #[inline]
    pub fn histograms_enabled(&self) -> bool {
        self.level.load(Ordering::Relaxed) >= StatsLevel::Standard as u8
    }

    #[inline]
    pub fn detailed_enabled(&self) -> bool {
        self.level.load(Ordering::Relaxed) >= StatsLevel::Detailed as u8
    }
}

/// Cache-line-aligned wrapper preventing false sharing across per-core shards.
#[repr(align(64))]
struct CacheAligned<T>(T);

static NEXT_THREAD_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_SHARD_ID: Cell<usize> = const { Cell::new(usize::MAX) };
}

#[inline]
fn current_thread_shard() -> usize {
    THREAD_SHARD_ID.with(|cell| {
        let id = cell.get();
        if id != usize::MAX {
            id
        } else {
            let assigned = NEXT_THREAD_SHARD.fetch_add(1, Ordering::Relaxed);
            cell.set(assigned);
            assigned
        }
    })
}

/// Per-core/per-worker cache-line-aligned array modeled on RocksDB's `CoreLocalArray<T>`.
///
/// Each worker thread is deterministically assigned a shard index once in TLS (zero syscalls
/// per sample) and indexes `shards[id & mask]`.
pub struct CoreLocal<T> {
    shards: Box<[CacheAligned<T>]>,
    mask: usize,
}

impl<T: Default> Default for CoreLocal<T> {
    fn default() -> Self {
        Self::new(T::default)
    }
}

impl<T> CoreLocal<T> {
    /// Create a sharded array sized to `available_parallelism().next_power_of_two()`,
    /// clamped to `[1, 128]`.
    pub fn new(mut init: impl FnMut() -> T) -> Self {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .clamp(1, 128)
            .next_power_of_two();
        Self::with_shards(cores, &mut init)
    }

    /// Create a sharded array with an explicit power-of-two shard count.
    pub fn with_shards(count: usize, mut init: impl FnMut() -> T) -> Self {
        let n = count.clamp(1, 128).next_power_of_two();
        let mut v = Vec::with_capacity(n);
        for _ in 0..n {
            v.push(CacheAligned(init()));
        }
        Self {
            shards: v.into_boxed_slice(),
            mask: n - 1,
        }
    }

    #[inline]
    pub fn get(&self) -> &T {
        let idx = current_thread_shard() & self.mask;
        // SAFETY: `mask == shards.len() - 1` and `shards.len()` is a non-zero power of two.
        &self.shards[idx].0
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.shards.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.shards.iter().map(|s| &s.0)
    }
}

/// Number of internal logarithmic buckets in [`LogHistogram`]:
/// - Buckets `0..4`: exact microsecond values `0, 1, 2, 3`.
/// - Buckets `4..100`: 24 octaves (`exp = 2..26`, `4 us .. 67_108_863 us`) × 4 sub-buckets.
/// - Bucket `100`: overflow (`>= 67_108_864 us`).
pub const LOG_HIST_BUCKETS: usize = 101;

const MAX_FINITE_EXP: u32 = 25; // covers up to 2^26 - 1 = 67_108_863 us (~67.1s)

/// Standard Prometheus latency bucket upper bounds (microseconds) exported on `/metrics`.
/// Includes `broker-core`'s legacy bounds (`1000, 5000, 20000, 100000, 500000`) plus
/// sub-millisecond and multi-second bounds for tail latency diagnosis.
pub const PROM_LATENCY_BOUNDS_US: [u64; 14] = [
    100, 250, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 500_000, 1_000_000,
    5_000_000, 60_000_000,
];

/// Map a microsecond sample to its internal bucket index in O(1) via `leading_zeros()`.
#[inline]
pub const fn log_bucket_index(us: u64) -> usize {
    if us < 4 {
        return us as usize;
    }
    let exp = 63 - us.leading_zeros();
    if exp > MAX_FINITE_EXP {
        return LOG_HIST_BUCKETS - 1;
    }
    let sub = ((us >> (exp - 2)) & 0b11) as usize;
    4 + ((exp as usize - 2) << 2) + sub
}

/// Inclusive lower and upper bounds `(lo, hi)` (microseconds) for an internal bucket index.
#[inline]
pub const fn log_bucket_bounds(idx: usize) -> (u64, u64) {
    if idx < 4 {
        let v = idx as u64;
        return (v, v);
    }
    if idx >= LOG_HIST_BUCKETS - 1 {
        let lo = 1u64 << (MAX_FINITE_EXP + 1);
        return (lo, u64::MAX);
    }
    let offset = idx - 4;
    let exp = (offset >> 2) as u32 + 2;
    let sub = (offset & 0b11) as u64;
    let step = 1u64 << (exp - 2);
    let base = 1u64 << exp;
    let lo = base + sub * step;
    let hi = lo + step - 1;
    (lo, hi)
}

/// Lock-free logarithmic histogram modeled on RocksDB's `HistogramStat`.
///
/// Hot-path updates use only `Ordering::Relaxed` atomics with zero locks.
pub struct LogHistogram {
    buckets: [AtomicU64; LOG_HIST_BUCKETS],
    count: AtomicU64,
    sum_us: AtomicU64,
    min_us: AtomicU64,
    max_us: AtomicU64,
}

impl Default for LogHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LogHistogram {
    pub fn new() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            count: AtomicU64::new(0),
            sum_us: AtomicU64::new(0),
            min_us: AtomicU64::new(u64::MAX),
            max_us: AtomicU64::new(0),
        }
    }

    /// Record one sample in microseconds (lock-free, relaxed atomics).
    ///
    /// Updates `buckets`, `sum_us`, `min_us`, and `max_us` before incrementing `count`
    /// so a concurrent `merge_into` seeing `count > 0` observes initialized bounds.
    #[inline]
    pub fn add(&self, us: u64) {
        let idx = log_bucket_index(us);
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.min_us.fetch_min(us, Ordering::Relaxed);
        self.max_us.fetch_max(us, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    /// Merge this shard into an immutable scrape-time [`LogHistogramSnapshot`].
    pub fn merge_into(&self, dst: &mut LogHistogramSnapshot) {
        let c = self.count.load(Ordering::Relaxed);
        if c == 0 {
            return;
        }
        dst.count = dst.count.saturating_add(c);
        dst.sum_us = dst
            .sum_us
            .saturating_add(self.sum_us.load(Ordering::Relaxed));
        let mn = self.min_us.load(Ordering::Relaxed);
        if mn < dst.min_us {
            dst.min_us = mn;
        }
        let mx = self.max_us.load(Ordering::Relaxed);
        if mx > dst.max_us {
            dst.max_us = mx;
        }
        for (dst_b, src_b) in dst.buckets.iter_mut().zip(self.buckets.iter()) {
            let v = src_b.load(Ordering::Relaxed);
            if v > 0 {
                *dst_b = dst_b.saturating_add(v);
            }
        }
    }
}

/// Merged point-in-time snapshot of one or more [`LogHistogram`] shards.
#[derive(Debug, Clone)]
pub struct LogHistogramSnapshot {
    pub buckets: [u64; LOG_HIST_BUCKETS],
    pub count: u64,
    pub sum_us: u64,
    pub min_us: u64,
    pub max_us: u64,
}

impl Default for LogHistogramSnapshot {
    fn default() -> Self {
        Self {
            buckets: [0; LOG_HIST_BUCKETS],
            count: 0,
            sum_us: 0,
            min_us: u64::MAX,
            max_us: 0,
        }
    }
}

impl LogHistogramSnapshot {
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn avg_us(&self) -> f64 {
        if self.count == 0 {
            0.0
        } else {
            self.sum_us as f64 / self.count as f64
        }
    }

    /// Estimate percentile `p` (`0.0..=100.0`) with linear interpolation inside the
    /// matching logarithmic bucket, clamped to `[min_us, max_us]` (matching RocksDB's
    /// `HistogramStat::Percentile`).
    pub fn percentile(&self, p: f64) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        let has_bounds = self.min_us <= self.max_us;
        let p = p.clamp(0.0, 100.0);
        let threshold = self.count as f64 * (p / 100.0);
        let mut cumulative = 0u64;
        for (idx, &bucket_count) in self.buckets.iter().enumerate() {
            cumulative += bucket_count;
            if cumulative as f64 >= threshold && bucket_count > 0 {
                let (lo, hi) = log_bucket_bounds(idx);
                let left_sum = (cumulative - bucket_count) as f64;
                let pos = ((threshold - left_sum) / bucket_count as f64).clamp(0.0, 1.0);
                let hi_clamped = if has_bounds { hi.min(self.max_us) } else { hi };
                let lo_clamped = lo.min(hi_clamped);
                let est = lo_clamped as f64 + (hi_clamped - lo_clamped) as f64 * pos;
                return if has_bounds {
                    est.clamp(self.min_us as f64, self.max_us as f64)
                } else {
                    est
                };
            }
        }
        if has_bounds { self.max_us as f64 } else { 0.0 }
    }

    /// Cumulative sample count with value `<= bound_us` (conservative: includes buckets
    /// whose upper bound is `<= bound_us`, plus linear share of a straddling bucket).
    pub fn cumulative_le(&self, bound_us: u64) -> u64 {
        let mut total = 0u64;
        for (idx, &c) in self.buckets.iter().enumerate() {
            if c == 0 {
                continue;
            }
            let (lo, hi) = log_bucket_bounds(idx);
            if hi <= bound_us {
                total += c;
            } else if lo <= bound_us {
                // Bucket straddles `bound_us`: interpolate proportionally.
                let span = (hi - lo + 1) as f64;
                let covered = (bound_us - lo + 1) as f64;
                total += ((c as f64) * (covered / span)).round() as u64;
                break;
            } else {
                break;
            }
        }
        total.min(self.count)
    }

    /// Write standard Prometheus histogram series (`_bucket`, `_sum`, `_count`)
    /// using [`PROM_LATENCY_BOUNDS_US`]. `labels` is the comma-separated label list
    /// without surrounding braces (e.g. `node_id="en1",phase="local"`).
    ///
    /// Callers exporting multiple label sets for the same histogram should emit all
    /// `write_prometheus_histogram` series contiguously under `# TYPE <name> histogram`,
    /// followed by a separate `# TYPE <name>_max gauge` block calling
    /// [`Self::write_prometheus_max`], to keep metric families contiguous.
    pub fn write_prometheus_histogram(&self, out: &mut String, metric_name: &str, labels: &str) {
        let prefix = if labels.is_empty() {
            String::new()
        } else {
            format!("{labels},")
        };
        let mut prev = 0u64;
        for &bound in &PROM_LATENCY_BOUNDS_US {
            let cum = self.cumulative_le(bound).max(prev);
            prev = cum;
            let _ = writeln!(out, "{metric_name}_bucket{{{prefix}le=\"{bound}\"}} {cum}");
        }
        let _ = writeln!(
            out,
            "{metric_name}_bucket{{{prefix}le=\"+Inf\"}} {}",
            self.count
        );
        if labels.is_empty() {
            let _ = writeln!(out, "{metric_name}_sum {}", self.sum_us);
            let _ = writeln!(out, "{metric_name}_count {}", self.count);
        } else {
            let _ = writeln!(out, "{metric_name}_sum{{{labels}}} {}", self.sum_us);
            let _ = writeln!(out, "{metric_name}_count{{{labels}}} {}", self.count);
        }
    }

    /// Write the companion `{metric_name}_max` gauge sample for one label set.
    pub fn write_prometheus_max(&self, out: &mut String, metric_name: &str, labels: &str) {
        if labels.is_empty() {
            let _ = writeln!(out, "{metric_name}_max {}", self.max_us);
        } else {
            let _ = writeln!(out, "{metric_name}_max{{{labels}}} {}", self.max_us);
        }
    }

    /// Convenience helper emitting one histogram series (`_bucket`, `_sum`, `_count`)
    /// followed by its `# TYPE {metric_name}_max gauge` sample. For multi-label-set
    /// histograms, prefer [`Self::write_prometheus_histogram`] + [`Self::write_prometheus_max`]
    /// so families are not interleaved.
    pub fn write_prometheus(&self, out: &mut String, metric_name: &str, labels: &str) {
        self.write_prometheus_histogram(out, metric_name, labels);
        let _ = writeln!(out, "# TYPE {metric_name}_max gauge");
        self.write_prometheus_max(out, metric_name, labels);
    }
}

/// One captured slow-operation sample from the cold-path attribution ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlowEvent {
    pub timestamp_ms: u64,
    pub stream_id: u32,
    pub epoch: u32,
    pub phase: &'static str,
    pub code: i16,
    pub duration_us: u64,
}

const DEFAULT_SLOW_RING_CAPACITY: usize = 64;

/// Cold-path slow-operation ring buffer.
///
/// The hot path performs only one relaxed atomic load and integer compare (`duration_us <
/// threshold`). The mutex is acquired strictly on the cold path when an operation exceeds
/// `threshold_us`.
pub struct SlowEventTracker {
    threshold_us: AtomicU64,
    slow_total: AtomicU64,
    capacity: usize,
    ring: Mutex<VecDeque<SlowEvent>>,
}

impl Default for SlowEventTracker {
    fn default() -> Self {
        Self::new(crate::config::DEFAULT_SLOW_THRESHOLD_US)
    }
}

impl SlowEventTracker {
    pub fn new(threshold_us: u64) -> Self {
        Self::with_capacity(threshold_us, DEFAULT_SLOW_RING_CAPACITY)
    }

    pub fn with_capacity(threshold_us: u64, capacity: usize) -> Self {
        let cap = capacity.max(1);
        Self {
            threshold_us: AtomicU64::new(threshold_us),
            slow_total: AtomicU64::new(0),
            capacity: cap,
            ring: Mutex::new(VecDeque::with_capacity(cap)),
        }
    }

    #[inline]
    pub fn set_threshold_us(&self, threshold_us: u64) {
        self.threshold_us.store(threshold_us, Ordering::Relaxed);
    }

    #[inline]
    pub fn threshold_us(&self) -> u64 {
        self.threshold_us.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn slow_total(&self) -> u64 {
        self.slow_total.load(Ordering::Relaxed)
    }

    /// Record a slow event only when `threshold_us > 0` and `duration_us >= threshold_us`.
    #[inline]
    pub fn maybe_record(
        &self,
        stream_id: u32,
        epoch: u32,
        phase: &'static str,
        code: i16,
        duration_us: u64,
    ) {
        let threshold = self.threshold_us.load(Ordering::Relaxed);
        if threshold == 0 || duration_us < threshold {
            return;
        }
        self.record_cold(stream_id, epoch, phase, code, duration_us);
    }

    #[cold]
    #[inline(never)]
    #[optimize(size)]
    fn record_cold(
        &self,
        stream_id: u32,
        epoch: u32,
        phase: &'static str,
        code: i16,
        duration_us: u64,
    ) {
        self.slow_total.fetch_add(1, Ordering::Relaxed);
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let mut ring = self.ring.lock();
        if ring.len() >= self.capacity {
            ring.pop_front();
        }
        ring.push_back(SlowEvent {
            timestamp_ms,
            stream_id,
            epoch,
            phase,
            code,
            duration_us,
        });
    }

    /// Return a point-in-time copy of the captured slow events (oldest first).
    pub fn snapshot(&self) -> Vec<SlowEvent> {
        self.ring.lock().iter().copied().collect()
    }

    /// Render captured slow events as plain text for `/debug/slow`.
    #[optimize(size)]
    pub fn format_text(&self) -> String {
        let events = self.snapshot();
        let mut out = String::with_capacity(events.len() * 80 + 64);
        let _ = writeln!(
            out,
            "threshold_us={} slow_total={} retained={}",
            self.threshold_us(),
            self.slow_total(),
            events.len()
        );
        for ev in events {
            let _ = writeln!(
                out,
                "ts_ms={} phase={} stream_id={} epoch={} code={} duration_us={}",
                ev.timestamp_ms, ev.phase, ev.stream_id, ev.epoch, ev.code, ev.duration_us
            );
        }
        out
    }
}

/// Set when a `fastrace` reporter is installed (`tracing` Cargo feature).
///
/// Hot paths load this with `Relaxed` and skip span construction when it is false,
/// so enabling the feature does not allocate trace strings unless export is active.
static TRACING_ACTIVE: AtomicBool = AtomicBool::new(false);

#[inline]
pub fn tracing_active() -> bool {
    TRACING_ACTIVE.load(Ordering::Relaxed)
}

#[inline]
pub fn set_tracing_active(active: bool) {
    TRACING_ACTIVE.store(active, Ordering::Relaxed);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_mapping_covers_full_range_monotonically() {
        let mut prev_idx = 0usize;
        for &v in &[
            0u64,
            1,
            2,
            3,
            4,
            7,
            8,
            15,
            16,
            100,
            350,
            1_000,
            5_000,
            12_000,
            20_000,
            100_000,
            1_000_000,
            60_000_000,
            100_000_000,
        ] {
            let idx = log_bucket_index(v);
            assert!(idx >= prev_idx, "bucket index must be monotonic at {v}");
            assert!(idx < LOG_HIST_BUCKETS);
            let (lo, hi) = log_bucket_bounds(idx);
            assert!(
                v >= lo && v <= hi,
                "value {v} outside bucket {idx} bounds [{lo}, {hi}]"
            );
            prev_idx = idx;
        }
    }

    #[test]
    fn multi_shard_merge_and_percentiles_are_accurate() {
        let local: CoreLocal<LogHistogram> = CoreLocal::with_shards(4, LogHistogram::new);
        let shards: Vec<&LogHistogram> = local.iter().collect();
        for i in 0..4_000u64 {
            // 99% around 300 us, 1% at 10_000 us
            let us = if i % 100 == 0 { 10_000 } else { 300 };
            shards[(i as usize) % shards.len()].add(us);
        }

        let mut snap = LogHistogramSnapshot::default();
        for shard in local.iter() {
            shard.merge_into(&mut snap);
        }

        assert_eq!(snap.count, 4_000);
        assert_eq!(snap.min_us, 300);
        assert_eq!(snap.max_us, 10_000);
        let p50 = snap.percentile(50.0);
        assert!((250.0..=360.0).contains(&p50), "p50={p50}");
        let p999 = snap.percentile(99.9);
        assert!((8_000.0..=10_000.0).contains(&p999), "p999={p999}");

        let mut prom = String::new();
        snap.write_prometheus(&mut prom, "test_lat_us", "phase=\"quorum\"");
        assert!(prom.contains("test_lat_us_count{phase=\"quorum\"} 4000"));
        assert!(prom.contains("test_lat_us_max{phase=\"quorum\"} 10000"));
        assert!(prom.contains("le=\"1000\""));
        assert!(prom.contains("le=\"+Inf\"} 4000"));
    }

    #[test]
    fn stats_level_gating_and_parsing() {
        let cell = AtomicStatsLevel::default();
        assert_eq!(cell.load(), StatsLevel::Standard);
        assert!(cell.tickers_enabled());
        assert!(cell.histograms_enabled());
        assert!(!cell.detailed_enabled());

        cell.set(StatsLevel::from_str_lossy("tickers_only"));
        assert!(cell.tickers_enabled());
        assert!(!cell.histograms_enabled());

        cell.set(StatsLevel::from_str_lossy("disable_all"));
        assert!(!cell.tickers_enabled());
        assert!(!cell.histograms_enabled());

        cell.set(StatsLevel::from_str_lossy("detailed"));
        assert!(cell.detailed_enabled());
    }

    #[test]
    fn slow_event_tracker_filters_fast_and_wraps_ring() {
        let tracker = SlowEventTracker::with_capacity(1_000, 3);
        tracker.maybe_record(1, 1, "local", 0, 300);
        tracker.maybe_record(1, 1, "quorum", 0, 999);
        assert_eq!(tracker.slow_total(), 0);
        assert!(tracker.snapshot().is_empty());

        for i in 0..5u32 {
            tracker.maybe_record(10 + i, 2, "quorum", 0, 2_000 + i as u64 * 1_000);
        }
        assert_eq!(tracker.slow_total(), 5);
        let events = tracker.snapshot();
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].stream_id, 12);
        assert_eq!(events[2].stream_id, 14);
        assert_eq!(events[2].duration_us, 6_000);
        let text = tracker.format_text();
        assert!(text.contains("slow_total=5"));
        assert!(text.contains("stream_id=14"));
    }

    #[test]
    fn percentile_handles_uninitialized_bounds_without_panicking() {
        let mut snap = LogHistogramSnapshot {
            count: 1,
            min_us: u64::MAX,
            max_us: 0,
            ..Default::default()
        };
        snap.buckets[log_bucket_index(500)] = 1;
        let p50 = snap.percentile(50.0);
        assert!(p50.is_finite() && p50 > 0.0, "p50={p50}");

        // Also handle count > 0 with no buckets observed yet.
        let empty_buckets = LogHistogramSnapshot {
            count: 1,
            min_us: u64::MAX,
            max_us: 0,
            ..Default::default()
        };
        assert_eq!(empty_buckets.percentile(99.0), 0.0);
    }
}

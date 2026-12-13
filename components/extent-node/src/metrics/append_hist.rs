//! RocksDB-style per-core lock-free latency histograms and cold-path slow-request
//! tracker for `ExtentNode`.
//!
//! Hot-path updates use `common::stats::CoreLocal<LogHistogram>` (relaxed atomics,
//! zero mutexes, zero heap allocations, bounded `O(cores)` memory regardless of
//! stream count). Only samples exceeding `slow_append_threshold_us` enter the
//! bounded `SlowEventTracker` ring with `(stream_id, epoch, phase, duration_us)`.

use std::fmt::Write as _;
use std::time::Duration;

use common::stats::{
    AtomicStatsLevel, CoreLocal, LogHistogram, LogHistogramSnapshot, SlowEventTracker, StatsLevel,
};
use common::types::{Epoch, StreamId};

/// Fixed latency phases recorded on `ExtentNode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum EnLatencyPhase {
    /// Primary append arrival until local arena commit (before replication wait).
    PrimaryAppendLocal = 0,
    /// Primary local commit (`PendingAck.created_at`) until quorum ACK is sent.
    PrimaryAppendQuorum = 1,
    /// Primary total request latency (`arrival -> quorum ACK sent`).
    PrimaryAppendE2e = 2,
    /// Secondary `Forward` / `ForwardBatch` write latency (recorded at `Detailed` level).
    SecondaryForward = 3,
}

impl EnLatencyPhase {
    const COUNT: usize = 4;

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PrimaryAppendLocal => "local",
            Self::PrimaryAppendQuorum => "quorum",
            Self::PrimaryAppendE2e => "e2e",
            Self::SecondaryForward => "secondary_forward",
        }
    }
}

/// Per-core lock-free latency stats + cold-path slow-event attribution for one `ExtentNode`.
pub struct EnLatencyStats {
    level: AtomicStatsLevel,
    shards: CoreLocal<[LogHistogram; EnLatencyPhase::COUNT]>,
    slow: SlowEventTracker,
}

impl Default for EnLatencyStats {
    fn default() -> Self {
        Self::new(
            StatsLevel::Standard,
            common::config::DEFAULT_SLOW_THRESHOLD_US,
        )
    }
}

impl EnLatencyStats {
    pub fn new(level: StatsLevel, slow_threshold_us: u64) -> Self {
        Self {
            level: AtomicStatsLevel::new(level),
            shards: CoreLocal::new(|| std::array::from_fn(|_| LogHistogram::new())),
            slow: SlowEventTracker::new(slow_threshold_us),
        }
    }

    #[inline]
    pub fn set_level(&self, level: StatsLevel) {
        self.level.set(level);
    }

    #[inline]
    pub fn level(&self) -> StatsLevel {
        self.level.load()
    }

    #[inline]
    pub fn histograms_enabled(&self) -> bool {
        self.level.histograms_enabled()
    }

    #[inline]
    pub fn detailed_enabled(&self) -> bool {
        self.level.detailed_enabled()
    }

    #[inline]
    pub fn set_slow_threshold_us(&self, threshold_us: u64) {
        self.slow.set_threshold_us(threshold_us);
    }

    /// Record one latency sample for `phase` into the calling thread's cache-line-aligned
    /// shard, and capture `(stream_id, epoch, phase, us)` on the cold path when slow.
    #[inline]
    pub fn record(&self, phase: EnLatencyPhase, stream_id: StreamId, epoch: Epoch, d: Duration) {
        let enabled = match phase {
            EnLatencyPhase::SecondaryForward => self.detailed_enabled(),
            _ => self.histograms_enabled(),
        };
        if !enabled {
            return;
        }
        let us = u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        self.shards.get()[phase as usize].add(us);
        self.slow
            .maybe_record(stream_id.0, epoch.0, phase.as_str(), 0, us);
    }

    /// Merge all per-core shards for `phase` into a point-in-time snapshot.
    pub fn snapshot(&self, phase: EnLatencyPhase) -> LogHistogramSnapshot {
        let mut snap = LogHistogramSnapshot::default();
        let idx = phase as usize;
        for shard in self.shards.iter() {
            shard[idx].merge_into(&mut snap);
        }
        snap
    }

    /// Total slow samples recorded since node startup.
    #[inline]
    pub fn slow_total(&self) -> u64 {
        self.slow.slow_total()
    }

    /// Render captured slow events for `GET /debug/slow`.
    pub fn format_slow_events(&self) -> String {
        self.slow.format_text()
    }

    /// Append Prometheus histograms and slow counter. `base` is the node label set without braces.
    pub fn write_prometheus(&self, out: &mut String, base: &str) {
        let phases = [
            EnLatencyPhase::PrimaryAppendLocal,
            EnLatencyPhase::PrimaryAppendQuorum,
            EnLatencyPhase::PrimaryAppendE2e,
        ];
        let snapshots: Vec<(EnLatencyPhase, LogHistogramSnapshot)> = phases
            .into_iter()
            .map(|p| (p, self.snapshot(p)))
            .filter(|(_, s)| !s.is_empty())
            .collect();

        if !snapshots.is_empty() {
            let _ = writeln!(
                out,
                "# HELP en_primary_append_duration_us Primary append latency in microseconds across all per-core shards (phase=local|quorum|e2e)."
            );
            let _ = writeln!(out, "# TYPE en_primary_append_duration_us histogram");
            for (phase, snap) in &snapshots {
                let labels = format!("{base},phase=\"{}\"", phase.as_str());
                snap.write_prometheus(out, "en_primary_append_duration_us", &labels);
            }
        }

        let sec = self.snapshot(EnLatencyPhase::SecondaryForward);
        if !sec.is_empty() {
            let _ = writeln!(
                out,
                "# HELP en_secondary_forward_duration_us Secondary forward write latency in microseconds."
            );
            let _ = writeln!(out, "# TYPE en_secondary_forward_duration_us histogram");
            sec.write_prometheus(out, "en_secondary_forward_duration_us", base);
        }

        let _ = writeln!(
            out,
            "# HELP en_primary_append_slow_total Monotonic count of append samples exceeding slow_append_threshold_us."
        );
        let _ = writeln!(out, "# TYPE en_primary_append_slow_total counter");
        let _ = writeln!(
            out,
            "en_primary_append_slow_total{{{base}}} {}",
            self.slow.slow_total()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_phases_merges_shards_and_captures_slow_events() {
        let stats = EnLatencyStats::new(StatsLevel::Standard, 1_000);
        stats.record(
            EnLatencyPhase::PrimaryAppendLocal,
            StreamId(7),
            Epoch(3),
            Duration::from_micros(120),
        );
        stats.record(
            EnLatencyPhase::PrimaryAppendQuorum,
            StreamId(7),
            Epoch(3),
            Duration::from_millis(12),
        );
        stats.record(
            EnLatencyPhase::PrimaryAppendE2e,
            StreamId(7),
            Epoch(3),
            Duration::from_micros(12_120),
        );
        // SecondaryForward is gated on Detailed level.
        stats.record(
            EnLatencyPhase::SecondaryForward,
            StreamId(7),
            Epoch(3),
            Duration::from_micros(50),
        );
        assert!(stats.snapshot(EnLatencyPhase::SecondaryForward).is_empty());

        let mut out = String::new();
        stats.write_prometheus(&mut out, "node_id=\"en1\",az=\"az\",pg=\"pg\"");
        assert!(out.contains("phase=\"local\""));
        assert!(out.contains("phase=\"quorum\""));
        assert!(out.contains("phase=\"e2e\""));
        assert!(out.contains("en_primary_append_duration_us_max{node_id=\"en1\",az=\"az\",pg=\"pg\",phase=\"quorum\"} 12000"));
        assert!(
            out.contains("en_primary_append_slow_total{node_id=\"en1\",az=\"az\",pg=\"pg\"} 2")
        );

        let slow_txt = stats.format_slow_events();
        assert!(slow_txt.contains("stream_id=7"));
        assert!(slow_txt.contains("epoch=3"));
        assert!(slow_txt.contains("phase=quorum"));
        assert!(slow_txt.contains("duration_us=12000"));
    }

    #[test]
    fn tickers_only_skips_histograms_and_slow_tracker() {
        let stats = EnLatencyStats::new(StatsLevel::TickersOnly, 100);
        stats.record(
            EnLatencyPhase::PrimaryAppendLocal,
            StreamId(1),
            Epoch(1),
            Duration::from_millis(5),
        );
        assert!(
            stats
                .snapshot(EnLatencyPhase::PrimaryAppendLocal)
                .is_empty()
        );
        assert_eq!(stats.slow_total(), 0);
    }
}

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hdrhistogram::Histogram;
use parking_lot::Mutex;

pub(crate) struct RoleCounters {
    records: AtomicU64,
    ops: AtomicU64,
    bytes: AtomicU64,
    errors: AtomicU64,
    reconnects: AtomicU64,
    latency_hists: Vec<Mutex<Histogram<u64>>>,
    e2e_hists: Option<Vec<Mutex<Histogram<u64>>>>,
}

pub(crate) struct RoleSnapshot {
    pub(crate) records: u64,
    pub(crate) ops: u64,
    pub(crate) bytes: u64,
    pub(crate) errors: u64,
    pub(crate) reconnects: u64,
    pub(crate) latency_hist: Histogram<u64>,
    pub(crate) e2e_hist: Option<Histogram<u64>>,
}

impl RoleCounters {
    pub(crate) fn new(shards: usize, track_e2e: bool) -> Self {
        let shards = shards.max(1);
        let latency_hists = (0..shards)
            .map(|_| Mutex::new(Histogram::new_with_bounds(1, 60_000_000, 3).unwrap()))
            .collect();
        let e2e_hists = if track_e2e {
            Some(
                (0..shards)
                    .map(|_| Mutex::new(Histogram::new_with_bounds(1, 60_000_000, 3).unwrap()))
                    .collect(),
            )
        } else {
            None
        };
        Self {
            records: AtomicU64::new(0),
            ops: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            latency_hists,
            e2e_hists,
        }
    }

    pub(crate) fn record_success(
        &self,
        worker_id: usize,
        records: u64,
        payload_bytes: u64,
        latency: Duration,
    ) {
        self.records.fetch_add(records, Ordering::Relaxed);
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(payload_bytes, Ordering::Relaxed);
        let us = (latency.as_micros() as u64).clamp(1, 60_000_000);
        let idx = worker_id % self.latency_hists.len();
        let _ = self.latency_hists[idx].lock().record(us);
    }

    pub(crate) fn record_e2e_batch(&self, worker_id: usize, samples_us: &[u64]) {
        if samples_us.is_empty() {
            return;
        }
        if let Some(ref hists) = self.e2e_hists {
            let idx = worker_id % hists.len();
            let mut guard = hists[idx].lock();
            for &us in samples_us {
                let _ = guard.record(us.clamp(1, 60_000_000));
            }
        }
    }

    pub(crate) fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot_and_reset(&self) -> RoleSnapshot {
        let records = self.records.swap(0, Ordering::Relaxed);
        let ops = self.ops.swap(0, Ordering::Relaxed);
        let bytes = self.bytes.swap(0, Ordering::Relaxed);
        let errors = self.errors.swap(0, Ordering::Relaxed);
        let reconnects = self.reconnects.swap(0, Ordering::Relaxed);
        let mut latency_hist = Histogram::new_with_bounds(1, 60_000_000, 3).unwrap();
        for shard in &self.latency_hists {
            let mut guard = shard.lock();
            let _ = latency_hist.add(&*guard);
            guard.reset();
        }
        let e2e_hist = self.e2e_hists.as_ref().map(|hists| {
            let mut merged = Histogram::new_with_bounds(1, 60_000_000, 3).unwrap();
            for shard in hists {
                let mut guard = shard.lock();
                let _ = merged.add(&*guard);
                guard.reset();
            }
            merged
        });
        RoleSnapshot {
            records,
            ops,
            bytes,
            errors,
            reconnects,
            latency_hist,
            e2e_hist,
        }
    }
}

pub(crate) struct CumulativeStats {
    pub(crate) records: u64,
    pub(crate) ops: u64,
    pub(crate) bytes: u64,
    pub(crate) errors: u64,
    pub(crate) reconnects: u64,
    pub(crate) latency_hist: Histogram<u64>,
    pub(crate) e2e_hist: Option<Histogram<u64>>,
}

impl CumulativeStats {
    pub(crate) fn new(track_e2e: bool) -> Self {
        Self {
            records: 0,
            ops: 0,
            bytes: 0,
            errors: 0,
            reconnects: 0,
            latency_hist: Histogram::new_with_bounds(1, 60_000_000, 3).unwrap(),
            e2e_hist: if track_e2e {
                Some(Histogram::new_with_bounds(1, 60_000_000, 3).unwrap())
            } else {
                None
            },
        }
    }

    pub(crate) fn add(&mut self, snap: &RoleSnapshot) {
        self.records += snap.records;
        self.ops += snap.ops;
        self.bytes += snap.bytes;
        self.errors += snap.errors;
        self.reconnects += snap.reconnects;
        let _ = self.latency_hist.add(&snap.latency_hist);
        if let (Some(dst), Some(src)) = (&mut self.e2e_hist, &snap.e2e_hist) {
            let _ = dst.add(src);
        }
    }
}

/// Live mode only. Delivery callbacks and consumers can run on different threads.
/// Unlike interval counters, these totals survive reporting and reconnects.
#[derive(Default)]
pub(crate) struct PartitionProgress {
    pub(crate) produced: AtomicU64,
    pub(crate) consumed: AtomicU64,
    pub(crate) skipped: AtomicU64,
    pub(crate) discontinuities: AtomicU64,
}

impl PartitionProgress {
    pub(crate) fn delivered(&self, expected: &mut i64, offset: i64) {
        if offset != *expected {
            self.discontinuities.fetch_add(1, Ordering::Relaxed);
            self.skipped.fetch_add(
                offset.saturating_sub(*expected).max(0) as u64,
                Ordering::Relaxed,
            );
        }
        *expected = offset + 1;
        self.consumed.fetch_add(1, Ordering::Relaxed);
    }
}

/// Sample independently of the (potentially very long) reporting interval.
/// A caught-up partition may stay idle indefinitely; a lagging one must advance.
#[derive(Default)]
pub(crate) struct ProgressCheck {
    consumed: u64,
    behind_since: Option<Duration>,
    pub(crate) stalled: bool,
    pub(crate) peak_lag: u64,
}

impl ProgressCheck {
    pub(crate) fn sample(&mut self, progress: &PartitionProgress, elapsed: Duration) {
        let produced = progress.produced.load(Ordering::Relaxed);
        let consumed = progress.consumed.load(Ordering::Relaxed);
        let lag = produced.saturating_sub(consumed);
        self.peak_lag = self.peak_lag.max(lag);
        if lag == 0 || consumed != self.consumed {
            self.behind_since = None;
        }
        self.consumed = consumed;
        if lag > 0 {
            let since = *self.behind_since.get_or_insert(elapsed);
            self.stalled |= elapsed.saturating_sub(since) >= Duration::from_secs(10);
        }
    }
}

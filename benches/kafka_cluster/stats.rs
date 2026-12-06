use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use hdrhistogram::Histogram;

pub(crate) struct RoleCounters {
    records: AtomicU64,
    ops: AtomicU64,
    bytes: AtomicU64,
    errors: AtomicU64,
    reconnects: AtomicU64,
    latency_hist: Mutex<Histogram<u64>>,
    e2e_hist: Option<Mutex<Histogram<u64>>>,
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
    pub(crate) fn new(track_e2e: bool) -> Self {
        let latency_hist = Histogram::new_with_bounds(1, 60_000_000, 3).unwrap();
        let e2e_hist = if track_e2e {
            Some(Mutex::new(
                Histogram::new_with_bounds(1, 60_000_000, 3).unwrap(),
            ))
        } else {
            None
        };
        Self {
            records: AtomicU64::new(0),
            ops: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            latency_hist: Mutex::new(latency_hist),
            e2e_hist,
        }
    }

    pub(crate) fn record_success(&self, records: u64, payload_bytes: u64, latency: Duration) {
        self.records.fetch_add(records, Ordering::Relaxed);
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(payload_bytes, Ordering::Relaxed);
        let us = (latency.as_micros() as u64).clamp(1, 60_000_000);
        let _ = self.latency_hist.lock().unwrap().record(us);
    }

    pub(crate) fn record_e2e_batch(&self, samples_us: &[u64]) {
        if samples_us.is_empty() {
            return;
        }
        if let Some(ref hist) = self.e2e_hist {
            let mut guard = hist.lock().unwrap();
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
        let latency_hist = {
            let mut guard = self.latency_hist.lock().unwrap();
            let snap = guard.clone();
            guard.reset();
            snap
        };
        let e2e_hist = self.e2e_hist.as_ref().map(|h| {
            let mut guard = h.lock().unwrap();
            let snap = guard.clone();
            guard.reset();
            snap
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

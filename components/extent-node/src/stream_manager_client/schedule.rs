//! Scheduler samples are opt-in. Keep the scan off the heartbeat task and
//! publish only completed samples; never queue scans behind an overloaded EN.
use crate::{store::ExtentNodeStore, stream::Stream};
use common::schedule::{LoadReport, MAX_SAMPLES, StreamLoad, WINDOW_SECS};
use common::types::{ExtentState, StreamId};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

impl ExtentNodeStore {
    #[inline]
    pub(crate) fn record_schedule_bytes(&self, stream: &Stream, bytes: u64) {
        if self.scheduling.load(Ordering::Relaxed) {
            stream.schedule_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
pub(super) struct Sampler {
    next: Option<Instant>,
    seq: u64,
    previous: Option<Counters>,
    scan: Option<JoinHandle<(Counters, Option<LoadReport>)>>,
}

struct Counters {
    at: Instant,
    primary: u64,
    secondary: u64,
    read: u64,
    denials: u64,
    flush_errors: u64,
    streams: HashMap<StreamId, (u32, u8, u64)>,
}

impl Sampler {
    pub(super) fn request(&mut self, store: &ExtentNodeStore, enabled: bool) {
        if store.scheduling.swap(enabled, Ordering::Relaxed) != enabled {
            self.next = enabled.then(Instant::now);
            self.previous = None;
            self.scan = None;
        }
    }

    pub(super) fn poll(
        &mut self,
        store: &Arc<ExtentNodeStore>,
        incarnation: u64,
    ) -> Option<bytes::Bytes> {
        let deadline = self.next?;
        if let Some(scan) = &mut self.scan {
            use futures_util::FutureExt;
            let result = scan.now_or_never()?;
            self.scan = None;
            if let Ok((counters, report)) = result {
                self.previous = Some(counters);
                return report.map(|r| r.encode());
            }
        }
        let now = Instant::now();
        if now >= deadline {
            self.seq += 1;
            let seq = self.seq;
            let old = self.previous.take();
            self.next = Some(now + Duration::from_secs(WINDOW_SECS));
            let store = store.clone();
            self.scan = Some(tokio::task::spawn_blocking(move || {
                sample(&store, incarnation, seq, old)
            }));
        }
        None
    }
}

fn rate(bytes: u64, ms: u64) -> u64 {
    bytes.saturating_mul(1000) / ms.max(1)
}

fn sample(
    store: &ExtentNodeStore,
    incarnation: u64,
    sequence: u64,
    old: Option<Counters>,
) -> (Counters, Option<LoadReport>) {
    let metrics = &store.metrics;
    let mut current = Counters {
        at: Instant::now(),
        primary: metrics.primary_append_bytes_total.load(Ordering::Relaxed),
        secondary: metrics.secondary_append_bytes_total.load(Ordering::Relaxed),
        read: metrics.read_bytes_total.load(Ordering::Relaxed),
        denials: store.downstream.get().map_or(0, |d| d.stats().denials),
        flush_errors: metrics.s3_flushes_err_total.load(Ordering::Relaxed),
        streams: HashMap::new(),
    };
    let elapsed_ms = old
        .as_ref()
        .map_or(0, |c| current.at.duration_since(c.at).as_millis() as u64);
    let mut rows = Vec::new();
    let mut fanout = 0u64;
    let mut impaired = store.is_s3_impaired();
    for (sid, stream) in store.streams.pin().iter() {
        let view = stream.view();
        let Some(rep) = &view.replica else { continue };
        let Some(tail) = view.extents.last() else {
            continue;
        };
        if stream.is_epoch_sealed(view.epoch)
            || tail.state() != ExtentState::Mutable
            || rep.epoch != view.epoch
        {
            continue;
        }
        let total = stream.schedule_bytes.load(Ordering::Relaxed);
        current
            .streams
            .insert(*sid, (view.epoch.0, rep.role, total));
        let Some(&(epoch, role, prev)) = old.as_ref().and_then(|o| o.streams.get(sid)) else {
            continue;
        };
        if epoch != view.epoch.0 || role != rep.role || total < prev {
            continue;
        }
        let delta = total - prev;
        if rep.is_primary() {
            fanout = fanout.saturating_add(
                delta.saturating_mul(rep.replication_factor.saturating_sub(1) as u64),
            );
        }
        if view.deferred_successor.is_some()
            || view.is_s3_backpressured()
            || store.forwarding_quarantined(*sid, view.epoch)
        {
            impaired = true;
            continue;
        }
        if delta > 0 && tail.epoch == view.epoch {
            rows.push(StreamLoad {
                stream: sid.0,
                epoch,
                extent: tail.id.0,
                role,
                rate: rate(delta, elapsed_ms),
                filled: tail.bytes_written(),
                capacity: tail.capacity(),
            });
        }
    }
    let Some(old) = old else {
        return (current, None);
    };
    rows.sort_unstable_by_key(|r| (std::cmp::Reverse(r.rate), r.stream));
    if rows.len() > MAX_SAMPLES {
        let rest = &mut rows[MAX_SAMPLES / 2..];
        rest.sort_unstable_by_key(|r| r.stream);
        rest.rotate_left((sequence as usize).wrapping_mul(MAX_SAMPLES / 2) % rest.len());
        rows.truncate(MAX_SAMPLES);
    }
    let report = LoadReport {
        incarnation,
        sequence,
        elapsed_ms,
        primary: rate(current.primary.saturating_sub(old.primary), elapsed_ms),
        secondary: rate(current.secondary.saturating_sub(old.secondary), elapsed_ms),
        outbound: rate(
            current.read.saturating_sub(old.read).saturating_add(fanout),
            elapsed_ms,
        ),
        arena_used: store.arena_budget.reserved_bytes(),
        arena_limit: store.arena_budget.max_bytes(),
        impaired: impaired
            || current.denials != old.denials
            || current.flush_errors != old.flush_errors,
        streams: rows,
    };
    (current, Some(report))
}

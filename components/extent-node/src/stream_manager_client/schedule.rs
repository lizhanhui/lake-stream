//! Scheduler samples are opt-in. Keep the scan off the heartbeat task and
//! publish only completed samples; never queue scans behind an overloaded EN.
use crate::{metrics::ResourceSampler, store::ExtentNodeStore, stream::Stream};
use common::schedule::{LoadReport, MAX_SAMPLES, NodeResources, StreamLoad, WINDOW_SECS};
use common::types::{ExtentState, StreamId};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

/// Flush backlog high-water mark beyond which a node is treated as impaired for
/// discretionary scheduling.
const MAX_SAFE_FLUSH_BACKLOG: u32 = 32;
/// Rotate the bottom-32 stream cohort every 3 windows (30s) so all replicas
/// observe the same medium-sized streams across enough consecutive windows for
/// EMA smoothing and cross-replica rate verification.
const COHORT_BUCKET_MS: u64 = 3 * WINDOW_SECS * 1000;

impl ExtentNodeStore {
    #[inline]
    pub(crate) fn record_schedule_ingest(&self, stream: &Stream, ops: u64, bytes: u64) {
        if self.scheduling.load(Ordering::Relaxed) {
            stream.schedule_bytes.fetch_add(bytes, Ordering::Relaxed);
            stream.schedule_ops.fetch_add(ops, Ordering::Relaxed);
        }
    }
}

pub(super) struct Sampler {
    next: Option<Instant>,
    seq: u64,
    previous: Option<Counters>,
    scan: Option<JoinHandle<(Counters, Option<LoadReport>)>>,
    sys: Arc<ResourceSampler>,
}

impl Default for Sampler {
    fn default() -> Self {
        Self {
            next: None,
            seq: 0,
            previous: None,
            scan: None,
            sys: Arc::new(ResourceSampler::new()),
        }
    }
}

struct Counters {
    at: Instant,
    primary: u64,
    secondary: u64,
    read: u64,
    denials: u64,
    flush_errors: u64,
    had_denials: bool,
    had_flush_errors: bool,
    streams: HashMap<StreamId, (u32, u8, u64, u64)>,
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
        let mut encoded = None;
        if let Some(scan) = &mut self.scan {
            use futures_util::FutureExt;
            let result = scan.now_or_never()?;
            self.scan = None;
            if let Ok((counters, report)) = result {
                self.previous = Some(counters);
                encoded = report.map(|r| r.encode());
            }
        }
        let now = Instant::now();
        if now >= deadline {
            self.seq += 1;
            let seq = self.seq;
            let old = self.previous.take();
            self.next = Some(now + Duration::from_secs(WINDOW_SECS));
            let store = store.clone();
            let sys = Arc::clone(&self.sys);
            self.scan = Some(tokio::task::spawn_blocking(move || {
                sample(&store, &sys, incarnation, seq, old)
            }));
        }
        encoded
    }
}

fn rate(value: u64, ms: u64) -> u64 {
    value.saturating_mul(1000) / ms.max(1)
}

/// Deterministic SplitMix64 mix so all replicas independently pick the same
/// rotating subset of medium-sized streams for the same coarse time bucket.
fn cohort_rank(bucket: u64, stream_id: u32) -> u64 {
    let mut z = bucket
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(u64::from(stream_id).wrapping_add(1));
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn select_candidates(rows: &mut Vec<StreamLoad>, bucket: u64) {
    rows.sort_unstable_by_key(|r| (std::cmp::Reverse(r.rate), r.stream));
    if rows.len() > MAX_SAMPLES {
        let rest = &mut rows[MAX_SAMPLES / 2..];
        rest.sort_unstable_by_key(|r| (cohort_rank(bucket, r.stream), r.stream));
        rows.truncate(MAX_SAMPLES);
    }
}

fn sample(
    store: &ExtentNodeStore,
    sys_sampler: &ResourceSampler,
    incarnation: u64,
    sequence: u64,
    old: Option<Counters>,
) -> (Counters, Option<LoadReport>) {
    let metrics = &store.metrics;
    let denials = store.downstream.get().map_or(0, |d| d.stats().denials);
    let flush_errors = metrics.s3_flushes_err_total.load(Ordering::Relaxed);
    let flush_backlog = metrics
        .s3_flushes_in_flight
        .load(Ordering::Relaxed)
        .min(u64::from(u32::MAX)) as u32;
    let denials_delta = old
        .as_ref()
        .map_or(0, |c| denials.saturating_sub(c.denials));
    let flush_errors_delta = old
        .as_ref()
        .map_or(0, |c| flush_errors.saturating_sub(c.flush_errors));

    let mut current = Counters {
        at: Instant::now(),
        primary: metrics.primary_append_bytes_total.load(Ordering::Relaxed),
        secondary: metrics.secondary_append_bytes_total.load(Ordering::Relaxed),
        read: metrics.read_bytes_total.load(Ordering::Relaxed),
        denials,
        flush_errors,
        had_denials: denials_delta > 0,
        had_flush_errors: flush_errors_delta > 0,
        streams: HashMap::new(),
    };
    let elapsed_ms = old
        .as_ref()
        .map_or(0, |c| current.at.duration_since(c.at).as_millis() as u64);
    let mut rows = Vec::new();
    let mut fanout = 0u64;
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
        let total_ops = stream.schedule_ops.load(Ordering::Relaxed);
        current
            .streams
            .insert(*sid, (view.epoch.0, rep.role, total, total_ops));
        let Some(&(epoch, role, prev, prev_ops)) = old.as_ref().and_then(|o| o.streams.get(sid))
        else {
            continue;
        };
        if epoch != view.epoch.0 || role != rep.role || total < prev || total_ops < prev_ops {
            continue;
        }
        let delta = total - prev;
        let ops_delta = total_ops - prev_ops;
        if rep.is_primary() {
            fanout = fanout.saturating_add(
                delta.saturating_mul(rep.replication_factor.saturating_sub(1) as u64),
            );
        }
        // Stream-local backpressure or quarantine excludes this stream from
        // discretionary moves without marking the entire node impaired.
        if view.deferred_successor.is_some()
            || view.is_s3_backpressured()
            || store.forwarding_quarantined(*sid, view.epoch)
        {
            continue;
        }
        if delta > 0 && tail.epoch == view.epoch {
            let age_secs = view
                .active_extent_created_at
                .map_or(0, |t| t.elapsed().as_secs().min(u64::from(u32::MAX)) as u32);
            rows.push(StreamLoad {
                stream: sid.0,
                epoch,
                extent: tail.id.0,
                role,
                rate: rate(delta, elapsed_ms),
                ops: rate(ops_delta, elapsed_ms),
                filled: tail.bytes_written(),
                capacity: tail.capacity(),
                age_secs,
            });
        }
    }
    let sys = sys_sampler.sample();
    let Some(old) = old else {
        return (current, None);
    };
    let bucket = common::producer_state::unix_now_ms() / COHORT_BUCKET_MS;
    select_candidates(&mut rows, bucket);

    let (journal_available, journal_capacity_bytes, journal_utilization_bps) =
        store.journal_resource_status();
    let cpu_utilization_bps = (sys.host_cpu_usage_ratio * 10_000.0)
        .round()
        .clamp(0.0, 10_000.0) as u16;
    let sustained_denials = denials_delta >= 5 || (denials_delta > 0 && old.had_denials);
    let sustained_flush_errors =
        flush_errors_delta >= 2 || (flush_errors_delta > 0 && old.had_flush_errors);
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
        flush_backlog,
        resources: NodeResources {
            memory_total_bytes: sys.host_memory_total_bytes,
            memory_available_bytes: sys.host_memory_available_bytes,
            cpu_cores: sys.cpu_cores.min(u64::from(u16::MAX)) as u16,
            cpu_utilization_bps,
            nic_bandwidth_bytes_per_sec: store.nic_bandwidth_bytes_per_sec,
            ingest_limit_bytes_per_sec: store.schedule_ingest_bytes_per_sec,
            outbound_limit_bytes_per_sec: store.schedule_outbound_bytes_per_sec,
            journal_available,
            journal_capacity_bytes,
            journal_utilization_bps,
        },
        impaired: store.is_s3_impaired()
            || flush_backlog >= MAX_SAFE_FLUSH_BACKLOG
            || sustained_denials
            || sustained_flush_errors,
        streams: rows,
    };
    (current, Some(report))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_bucket_selects_identical_medium_streams_across_differently_sized_nodes() {
        let mk = |stream: u32, rate: u64| StreamLoad {
            stream,
            epoch: 1,
            extent: 1,
            role: 0,
            rate,
            ops: 10,
            filled: 50,
            capacity: 100,
            age_secs: 600,
        };
        let mut node_a: Vec<_> = (1..=32)
            .map(|id| mk(id, 10_000 - u64::from(id)))
            .chain((33..=120).map(|id| mk(id, 100)))
            .collect();
        let mut node_b: Vec<_> = (1..=32)
            .map(|id| mk(id, 10_000 - u64::from(id)))
            .chain((33..=90).map(|id| mk(id, 100)))
            .collect();

        let bucket = 42;
        select_candidates(&mut node_a, bucket);
        select_candidates(&mut node_b, bucket);
        assert_eq!(node_a.len(), MAX_SAMPLES);
        assert_eq!(node_b.len(), MAX_SAMPLES);

        let b_ids: std::collections::HashSet<u32> = node_b.iter().map(|r| r.stream).collect();
        let a_medium_shared: Vec<u32> = node_a[MAX_SAMPLES / 2..]
            .iter()
            .map(|r| r.stream)
            .filter(|id| *id <= 90)
            .collect();
        assert!(!a_medium_shared.is_empty());
        for id in a_medium_shared {
            assert!(
                b_ids.contains(&id),
                "shared medium stream {id} missing from peer cohort"
            );
        }
    }

    #[tokio::test]
    async fn sampler_starts_next_scan_when_harvesting_at_or_past_deadline_and_reports_resources() {
        let mut store_inner = ExtentNodeStore::new();
        store_inner.set_max_memory_bytes(1024 * 1024 * 1024);
        store_inner.set_schedule_resource_limits(1_250_000_000, 400_000_000, 800_000_000);
        let store = Arc::new(store_inner);
        let mut sampler = Sampler::default();
        sampler.request(&store, true);

        // Poll 1 starts warmup scan 1.
        assert!(sampler.poll(&store, 7).is_none());
        assert!(sampler.scan.is_some());
        tokio::time::sleep(Duration::from_millis(50)).await;
        sampler.next = Some(Instant::now() - Duration::from_secs(1));

        // Poll 2 harvests scan 1 (report=None) AND immediately starts scan 2.
        assert!(sampler.poll(&store, 7).is_none());
        assert!(sampler.scan.is_some());
        assert_eq!(sampler.seq, 2);

        // Once scan 2 finishes, Poll 3 emits the encoded LoadReport with live resources.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let bytes = sampler
            .poll(&store, 7)
            .expect("scan 2 must emit LoadReport");
        let report = LoadReport::decode(&bytes).expect("valid LoadReport");
        assert_eq!(report.incarnation, 7);
        assert_eq!(report.sequence, 2);
        assert!(report.resources.cpu_cores >= 1);
        assert!(report.resources.memory_total_bytes > 0);
        assert_eq!(report.resources.nic_bandwidth_bytes_per_sec, 1_250_000_000);
        assert_eq!(report.resources.ingest_limit_bytes_per_sec, 400_000_000);
        assert_eq!(report.resources.outbound_limit_bytes_per_sec, 800_000_000);
        assert!(!report.resources.journal_available);
        assert_eq!(report.resources.journal_capacity_bytes, 0);
    }
}

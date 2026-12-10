use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::Guard;
use bytes::Bytes;
use common::types::{Epoch, TimestampType};
use crossbeam_channel::{Receiver, Sender};

use super::{Stream, StreamRoleState};
use crate::ack_queue::AckQueue;
use crate::store::{AppendJob, ReplicaInfo, StreamOps};

/// Recalibrate the TSC-backed wall clock against `SystemTime::now()` every 5 s
/// so NTP steps/slews and long-term TSC frequency drift never accumulate.
const WALL_CLOCK_RECALIBRATE_INTERVAL_NS: u64 = 5_000_000_000;

struct CalibratedWallClock {
    anchor: fastant::Anchor,
    drift_ns: AtomicI64,
    next_recalibrate_ns: AtomicU64,
}

#[cold]
#[inline(never)]
fn recalibrate_wall_clock(clock: &CalibratedWallClock, raw_ns: u64, expected_next: u64) {
    let next = raw_ns.saturating_add(WALL_CLOCK_RECALIBRATE_INTERVAL_NS);
    if clock
        .next_recalibrate_ns
        .compare_exchange(expected_next, next, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        let real_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let fresh_raw_ns = fastant::Instant::now().as_unix_nanos(&clock.anchor);
        let drift = (real_ns as i128 - fresh_raw_ns as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        clock.drift_ns.store(drift, Ordering::Relaxed);
    }
}

/// Process-wide `fastant` wall-clock anchor (~5 ns `rdtsc` Unix epoch ms without
/// syscalls on the hot path, periodically recalibrated against `SystemTime::now()`).
#[inline(always)]
fn fast_unix_now_ms() -> u64 {
    static CLOCK: OnceLock<CalibratedWallClock> = OnceLock::new();
    let clock = CLOCK.get_or_init(|| {
        let anchor = fastant::Anchor::new();
        let init_ns = fastant::Instant::now().as_unix_nanos(&anchor);
        CalibratedWallClock {
            anchor,
            drift_ns: AtomicI64::new(0),
            next_recalibrate_ns: AtomicU64::new(
                init_ns.saturating_add(WALL_CLOCK_RECALIBRATE_INTERVAL_NS),
            ),
        }
    });
    let raw_ns = fastant::Instant::now().as_unix_nanos(&clock.anchor);
    let next_recal = clock.next_recalibrate_ns.load(Ordering::Relaxed);
    if raw_ns >= next_recal {
        recalibrate_wall_clock(clock, raw_ns, next_recal);
    }
    let drift = clock.drift_ns.load(Ordering::Relaxed);
    raw_ns.saturating_add_signed(drift) / 1_000_000
}

impl Stream {
    /// Current epoch of this stream (lock-free atomic load).
    #[inline(always)]
    pub fn epoch(&self) -> Epoch {
        Epoch(self.epoch.load(Ordering::Acquire))
    }

    /// Borrow the current atomic `(epoch, sealed_epoch, replica)` snapshot with
    /// zero lock acquisition and zero `Arc::clone`.
    #[inline(always)]
    pub(crate) fn role_state(&self) -> Guard<Arc<StreamRoleState>> {
        self.role_state.load()
    }

    /// Clone an owned `Arc<StreamRoleState>` snapshot (for crossing `.await` or
    /// returning from `snapshot_for_read`).
    #[inline(always)]
    pub(crate) fn role_state_full(&self) -> Arc<StreamRoleState> {
        self.role_state.load_full()
    }

    /// Atomically publish a new `(epoch, replica)` while preserving any concurrent
    /// monotonic `sealed_epoch` fence.
    ///
    /// Callers changing extent membership + role state together must hold
    /// `self.inner.write()` (or `writers.lock()` -> `inner.write()`) so lock-free
    /// `snapshot_for_read` readers never observe split epoch/extent state.
    pub(crate) fn set_role_state(&self, epoch: Epoch, replica: Option<Arc<ReplicaInfo>>) {
        self.epoch.store(epoch.0, Ordering::Release);
        self.role_state.rcu(|prev| StreamRoleState {
            epoch,
            sealed_epoch: prev.sealed_epoch,
            replica: replica.clone(),
        });
    }

    /// Update the epoch (e.g., when RegisterExtent arrives for an already lazily-created extent).
    pub fn set_epoch(&self, epoch: Epoch) {
        self.epoch.store(epoch.0, Ordering::Release);
        self.role_state.rcu(|prev| StreamRoleState {
            epoch,
            sealed_epoch: prev.sealed_epoch,
            replica: prev.replica.clone(),
        });
    }

    /// Lock-free read of `max_extent_capacity` for hot-path payload bounds validation.
    #[inline(always)]
    pub fn max_extent_capacity(&self) -> u32 {
        self.max_extent_capacity.load(Ordering::Acquire)
    }

    /// Allocate the next monotonic server `LogAppendTime` (Unix epoch ms).
    ///
    /// Uses `fastant` TSC wall-clock (~5 ns) and a read-mostly fast path so calls
    /// within the same millisecond execute a single `Acquire` load (zero atomic
    /// RMW / cache-line write) while still synchronizing via `fetch_max` whenever
    /// the millisecond advances or `raise_timestamp_floor` raises the floor.
    #[inline]
    pub fn next_timestamp_ms(&self) -> u64 {
        let now_ms = fast_unix_now_ms();
        let prev = self.last_timestamp_ms.load(Ordering::Acquire);
        if now_ms > prev {
            let old = self.last_timestamp_ms.fetch_max(now_ms, Ordering::AcqRel);
            now_ms.max(old)
        } else {
            prev
        }
    }

    /// Monotonically raise the stream's `last_timestamp_ms` floor (safe from any thread).
    #[inline]
    pub fn raise_timestamp_floor(&self, floor_ms: u64) {
        if floor_ms > self.last_timestamp_ms.load(Ordering::Relaxed) {
            self.last_timestamp_ms.fetch_max(floor_ms, Ordering::AcqRel);
        }
    }

    /// Current monotonic timestamp watermark on this stream.
    #[inline]
    pub fn last_timestamp_ms(&self) -> u64 {
        self.last_timestamp_ms.load(Ordering::Acquire)
    }

    /// Return the per-stream timestamp assignment policy (`LogAppendTime` or `CreateTime`).
    #[inline]
    pub fn timestamp_type(&self) -> TimestampType {
        TimestampType::from_u8(self.timestamp_type.load(Ordering::Acquire))
            .unwrap_or(TimestampType::LogAppendTime)
    }

    /// Set the per-stream timestamp assignment policy (`LogAppendTime` or `CreateTime`).
    #[inline]
    pub fn set_timestamp_type(&self, timestamp_type: TimestampType) {
        self.timestamp_type
            .store(timestamp_type.as_u8(), Ordering::Release);
    }

    /// Apply SM-authoritative epoch metadata (`timestamp_floor_ms`, `trim_offset`)
    /// propagated via `RegisterExtent`.
    pub fn apply_epoch_metadata(&self, timestamp_floor_ms: u64, trim_offset: u64) {
        self.raise_timestamp_floor(timestamp_floor_ms);
        let mut inner = self.inner.write();
        inner.evicted_max_timestamp_ms = inner.evicted_max_timestamp_ms.max(timestamp_floor_ms);
        inner.trim_offset = inner.trim_offset.max(trim_offset);
    }

    /// Return the current SM-propagated `trim_offset` floor for this stream.
    #[inline]
    pub fn trim_offset(&self) -> u64 {
        self.inner.read().trim_offset
    }

    /// Check a single entry's idempotent producer sequence without mutating state.
    pub fn check_producer_sequence(
        &self,
        seq: common::types::EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> crate::producer_state::SequenceCheck {
        if !seq.is_enabled() {
            return crate::producer_state::SequenceCheck::NonIdempotent;
        }
        self.producer_state
            .lock()
            .check_entry(seq, offset_span, now_ms, expiration_ms)
    }

    /// Atomically pre-validate all entries in a multi-entry `AppendBatch` without mutating state.
    pub fn plan_producer_batch(
        &self,
        items: &[(u32, common::types::EntrySequence)],
        now_ms: u64,
        expiration_ms: u64,
    ) -> Result<crate::producer_state::BatchSequencePlan, (common::types::ErrorCode, String)> {
        if items.is_empty() || items.iter().all(|(_, s)| !s.is_enabled()) {
            return Ok(crate::producer_state::BatchSequencePlan::AllNew);
        }
        self.producer_state
            .lock()
            .plan_batch(items, now_ms, expiration_ms)
    }

    /// Record a committed (or replicated) single entry into this stream's `ProducerStateTable`.
    pub fn record_producer_committed(
        &self,
        seq: common::types::EntrySequence,
        base_offset: u64,
        offset_span: u32,
        timestamp_ms: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) {
        if !seq.is_enabled() {
            return;
        }
        self.producer_state.lock().record_committed(
            seq,
            base_offset,
            offset_span,
            timestamp_ms,
            now_ms,
            expiration_ms,
        );
    }

    /// Record a committed (or replicated) batch of 16-byte-framed entries into `ProducerStateTable`.
    #[allow(clippy::too_many_arguments)]
    pub fn record_producer_batch_committed(
        &self,
        sequences: &[common::types::EntrySequence],
        base_offset: u64,
        raw_payload: &[u8],
        entry_count: u32,
        ts_type: TimestampType,
        log_append_ts: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) {
        if sequences.is_empty()
            || sequences.len() != entry_count as usize
            || sequences.iter().all(|s| !s.is_enabled())
        {
            return;
        }
        let mut tbl = self.producer_state.lock();
        let mut pos = 0usize;
        let mut cur_offset = base_offset;
        for &seq in sequences {
            if pos + crate::extent::ENTRY_HEADER_SIZE > raw_payload.len() {
                break;
            }
            let (len, entry_ts, span) = crate::extent::decode_entry_header(&raw_payload[pos..]);
            pos += crate::extent::ENTRY_HEADER_SIZE;
            if pos + len > raw_payload.len() {
                break;
            }
            pos += len;
            let effective_ts = match ts_type {
                TimestampType::LogAppendTime => log_append_ts,
                TimestampType::CreateTime => entry_ts,
            };
            if seq.is_enabled() {
                tbl.record_committed(seq, cur_offset, span, effective_ts, now_ms, expiration_ms);
            }
            cur_offset = cur_offset.saturating_add(span as u64);
        }
    }

    /// Truncate uncommitted producer state entries above `committed_end_offset` (fallback seal).
    pub fn truncate_producer_state(&self, committed_end_offset: u64) {
        self.producer_state
            .lock()
            .truncate_from_offset(committed_end_offset);
    }

    /// Hydrate `ProducerStateTable` from a pre-validated snapshot (used on `RegisterExtent`).
    pub fn set_producer_state_table(&self, table: crate::producer_state::ProducerStateTable) {
        *self.producer_state.lock() = table;
    }

    /// Decode and hydrate `ProducerStateTable` from an SM-provided `RegisterExtent` snapshot blob,
    /// returning `Err` on corrupt magic/version/CRC (`IDP-003`).
    pub fn load_producer_state_snapshot(&self, blob: Option<&[u8]>) -> Result<(), String> {
        let Some(bytes) = blob.filter(|b| !b.is_empty()) else {
            return Ok(());
        };
        let table = crate::producer_state::ProducerStateTable::decode_snapshot(bytes)?;
        *self.producer_state.lock() = table;
        Ok(())
    }

    /// Encode a snapshot of this stream's `ProducerStateTable` (optionally clamped at `max_end_offset`).
    pub fn encode_producer_state_snapshot(
        &self,
        max_end_offset: Option<u64>,
        now_ms: u64,
        expiration_ms: u64,
    ) -> Option<Bytes> {
        self.producer_state
            .lock()
            .encode_snapshot(max_end_offset, now_ms, expiration_ms)
    }

    /// Return the stream-level in_flight counter (for pipelined group commit).
    pub(crate) fn in_flight(&self) -> &AtomicU64 {
        &self.in_flight
    }

    /// Return a reference to the high-priority admin sender channel.
    pub(crate) fn admin_tx(&self) -> &Sender<StreamOps> {
        &self.admin_tx
    }

    /// Return a reference to the high-priority admin receiver channel.
    pub(crate) fn admin_rx(&self) -> &Receiver<StreamOps> {
        &self.admin_rx
    }

    /// Return a reference to the job sender channel.
    pub(crate) fn job_tx(&self) -> &Sender<AppendJob> {
        &self.job_tx
    }

    /// Return a reference to the job receiver channel.
    pub(crate) fn job_rx(&self) -> &Receiver<AppendJob> {
        &self.job_rx
    }

    /// Get the AckQueue for this stream (Primary only). Returns `None` on Secondaries.
    pub(crate) fn ack_queue(&self) -> Option<&AckQueue> {
        self.ack_queue.get()
    }

    /// Initialize the AckQueue for this stream (Primary only, idempotent).
    /// Returns a reference to the (possibly pre-existing) AckQueue.
    pub(crate) fn init_ack_queue(
        &self,
        epoch: Epoch,
        required_acks: u32,
        timeout: Duration,
    ) -> &AckQueue {
        let queue = self
            .ack_queue
            .get_or_init(|| AckQueue::with_timeout(required_acks, timeout));
        queue.activate(epoch, required_acks);
        queue
    }

    pub(crate) fn deactivate_ack_queue(&self) {
        if let Some(queue) = self.ack_queue.get() {
            queue.deactivate();
        }
    }
}

//! Token-gated single-writer pipeline cell for [`Stream`].
//!
//! Encapsulates `in_flight: AtomicU64` and `UnsafeCell<StreamWriterState>` so
//! every stream mutation (Primary appends, Secondary forwards, SM control ops,
//! S3 flush eviction, TTL eviction, and shutdown seals) executes with exclusive
//! single-writer ownership and **zero `Mutex` / `RwLock`**.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::Arc;
#[cfg(debug_assertions)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::types::{Epoch, ErrorCode, ExtentId, StorageClass, TimestampType};
use rpc::frame::Frame;
use smallvec::SmallVec;
use tokio::runtime::Handle;

use super::{DeferredSuccessor, EvictedHistory, Stream, StreamView};
use crate::downstream::DownstreamSender;
use crate::extent::{Extent, ExtentWriter};
use crate::producer_state::ProducerStateTable;
use crate::store::{ForwardJob, ReplicaInfo, StreamJob, StreamOps};

/// All exclusively mutated per-stream state owned by the active `in_flight`
/// single-writer leader.
///
/// Never accessed concurrently: only a holder of `&mut LeaderGuard` or
/// `&mut OwnedLeaderGuard` (acquired on the `in_flight: 0 -> delta` transition)
/// may obtain `&mut StreamWriterState`, and references are strictly scoped to
/// synchronous closures so they can never cross `.await` points.
pub(crate) struct StreamWriterState {
    pub(crate) memory_window: Option<crate::extent::MemoryWindow>,
    pub(super) rollover_floor: u32,
    /// Exclusive `!Sync` writer handles for live extents (matching `extents`).
    pub(super) writers: Vec<ExtentWriter>,
    /// Pool of recycled or pre-allocated standby extent writers ready for reuse.
    pub(super) extent_pool: VecDeque<ExtentWriter>,
    /// Per-stream idempotent producer sequence/epoch state table.
    pub(super) producer_state: ProducerStateTable,

    // ── Authoritative lifecycle fields mirrored to `ArcSwap<StreamView>` ──
    pub(super) epoch: Epoch,
    pub(super) replica: Option<Arc<ReplicaInfo>>,
    pub(super) extents: SmallVec<[Extent; 8]>,
    pub(super) downstream_txs: SmallVec<[DownstreamSender; 4]>,
    pub(super) evicted: Arc<EvictedHistory>,
    pub(super) trim_offset: u64,
    pub(crate) writer_token: u64,
    pub(super) storage_class: StorageClass,
    pub(super) timestamp_type: TimestampType,
    pub(super) next_extent_id: ExtentId,
    pub(super) min_extent_capacity: u32,
    pub(super) max_extent_capacity: u32,
    pub(super) next_extent_capacity: u32,
    pub(super) growth_factor: u8,
    pub(super) active_extent_created_at: Option<Instant>,
    pub(super) max_extents: usize,
    pub(super) enable_extent_pool: bool,
    pub(super) deferred_successor: Option<DeferredSuccessor>,
}

impl StreamWriterState {
    pub(super) fn new() -> Self {
        Self {
            memory_window: None,
            rollover_floor: 0,
            writers: Vec::new(),
            extent_pool: VecDeque::new(),
            producer_state: ProducerStateTable::new(),
            epoch: Epoch(0),
            replica: None,
            extents: SmallVec::new(),
            downstream_txs: SmallVec::new(),
            evicted: Arc::new(EvictedHistory::default()),
            trim_offset: 0,
            writer_token: 0,
            storage_class: StorageClass::S3,
            timestamp_type: TimestampType::LogAppendTime,
            next_extent_id: ExtentId(0),
            min_extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
            max_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
            next_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
            growth_factor: DEFAULT_EXTENT_GROWTH_FACTOR,
            active_extent_created_at: None,
            max_extents: DEFAULT_CACHE_EXTENTS as usize,
            enable_extent_pool: false,
            deferred_successor: None,
        }
    }

    #[inline]
    pub(crate) fn active_writer_mut(&mut self) -> Option<&mut ExtentWriter> {
        self.writers.last_mut()
    }

    #[inline]
    pub(crate) fn find_writer_mut(&mut self, extent_id: ExtentId) -> Option<&mut ExtentWriter> {
        self.writers.iter_mut().find(|w| w.id == extent_id)
    }

    #[inline]
    pub(super) fn find_extent(&self, extent_id: ExtentId) -> Option<&Extent> {
        self.extents.iter().find(|e| e.id == extent_id)
    }

    pub(super) fn remove_writer(&mut self, extent_id: ExtentId) -> Option<ExtentWriter> {
        let pos = self.writers.iter().position(|w| w.id == extent_id)?;
        Some(self.writers.remove(pos))
    }

    pub(super) fn seal_extent(
        &mut self,
        extent_id: ExtentId,
        committed_offset: Option<u64>,
    ) -> Option<(u64, u64)> {
        let last = self.writers.last_mut()?;
        if last.id != extent_id {
            return None;
        }
        if last.state() == common::types::ExtentState::Immutable {
            return None;
        }
        let start_offset = last.start_offset.0;
        let end_offset = last.seal(committed_offset);
        Some((start_offset, end_offset))
    }

    /// Build a fresh immutable [`StreamView`] snapshot from this writer state,
    /// merging the externally fenced `sealed_epoch` and `is_deleted` flags.
    pub(super) fn build_view(&self, sealed_epoch: u64, is_deleted: bool) -> StreamView {
        StreamView {
            epoch: self.epoch,
            sealed_epoch,
            replica: if is_deleted {
                None
            } else {
                self.replica.clone()
            },
            extents: self.extents.clone(),
            downstream_txs: self.downstream_txs.clone(),
            evicted: Arc::clone(&self.evicted),
            trim_offset: self.trim_offset,
            writer_token: self.writer_token,
            storage_class: self.storage_class,
            timestamp_type: self.timestamp_type,
            next_extent_id: self.next_extent_id,
            min_extent_capacity: self.min_extent_capacity,
            max_extent_capacity: self.max_extent_capacity,
            next_extent_capacity: self.next_extent_capacity,
            growth_factor: self.growth_factor,
            active_extent_created_at: self.active_extent_created_at,
            max_extents: self.max_extents,
            enable_extent_pool: self.enable_extent_pool,
            deferred_successor: self.deferred_successor,
        }
    }
}

/// Lock-free single-writer container synchronizing exclusive access to
/// [`StreamWriterState`] via the `in_flight` atomic counter.
pub(super) struct StreamWriterCell {
    pub(super) in_flight: AtomicU64,
    state: UnsafeCell<StreamWriterState>,
    #[cfg(debug_assertions)]
    borrowed: AtomicBool,
}

// SAFETY: `StreamWriterState` is `Send` and is only ever dereferenced mutably
// by the single active holder of `in_flight` leadership (`0 -> delta` Acquire,
// released only when `in_flight` returns to `0` via Release).
unsafe impl Send for StreamWriterCell {}
unsafe impl Sync for StreamWriterCell {}

#[cfg(debug_assertions)]
struct DebugBorrowGuard<'a>(&'a AtomicBool);

#[cfg(debug_assertions)]
impl Drop for DebugBorrowGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl StreamWriterCell {
    pub(super) fn new() -> Self {
        Self {
            in_flight: AtomicU64::new(0),
            state: UnsafeCell::new(StreamWriterState::new()),
            #[cfg(debug_assertions)]
            borrowed: AtomicBool::new(false),
        }
    }

    /// Execute `f` with exclusive `&mut StreamWriterState`.
    ///
    /// # Safety
    /// Caller must currently hold exclusive `in_flight` leadership on this stream.
    #[inline(always)]
    unsafe fn with_state_mut_unchecked<R>(&self, f: impl FnOnce(&mut StreamWriterState) -> R) -> R {
        #[cfg(debug_assertions)]
        let _borrow_guard = {
            assert!(
                !self.borrowed.swap(true, Ordering::Acquire),
                "StreamWriterCell re-entrant or concurrent mutable borrow detected"
            );
            DebugBorrowGuard(&self.borrowed)
        };
        // SAFETY: Exclusive single-writer ownership is guaranteed by `in_flight`
        // leadership and verified in debug builds by `self.borrowed`.
        let state = unsafe { &mut *self.state.get() };
        f(state)
    }

    /// Acquire standalone exclusive leadership (`0 -> 1`) for direct unit-test
    /// or single-threaded `Stream` methods outside `ExtentNodeStore`.
    pub(super) fn with_standalone_mut<R>(&self, f: impl FnOnce(&mut StreamWriterState) -> R) -> R {
        while self
            .in_flight
            .compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::hint::spin_loop();
        }
        struct StandaloneRelease<'a>(&'a AtomicU64);
        impl Drop for StandaloneRelease<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Release);
            }
        }
        let _rel = StandaloneRelease(&self.in_flight);
        // SAFETY: `0 -> 1` CAS succeeded above and `_rel` decrements `1 -> 0` on exit.
        unsafe { self.with_state_mut_unchecked(f) }
    }
}

/// Stack-local exclusive leadership guard over a [`Stream`].
///
/// Acquired on the uncontended `in_flight: 0 -> delta` transition with zero
/// `Arc::clone` and zero heap allocation. Must not be held across `.await`;
/// call [`Self::finish`] or [`Self::into_owned`] before awaiting.
///
/// If dropped abnormally (e.g., panic unwind inside `with_state_mut`) while
/// followers or admin ops are already counted in `in_flight`, [`Drop`] hands
/// leadership to [`recover_abandoned_leadership`] so the stream never wedges.
pub(crate) struct LeaderGuard<'a> {
    stream: &'a Arc<Stream>,
    owned_slots: u64,
    active: bool,
}

impl<'a> LeaderGuard<'a> {
    #[inline(always)]
    pub(super) fn new(stream: &'a Arc<Stream>, owned_slots: u64) -> Self {
        Self {
            stream,
            owned_slots,
            active: true,
        }
    }

    /// Access `&mut StreamWriterState` synchronously under exclusive leadership.
    #[inline(always)]
    pub(crate) fn with_state_mut<R>(&mut self, f: impl FnOnce(&mut StreamWriterState) -> R) -> R {
        debug_assert!(self.active);
        // SAFETY: `self` was constructed upon acquiring `in_flight` leadership.
        unsafe { self.stream.writer_cell.with_state_mut_unchecked(f) }
    }

    /// Release `owned_slots` on `in_flight`.
    ///
    /// - Returns `None` on the uncontended fast path (`prev == owned_slots`) with
    ///   **zero `Arc::clone`**.
    /// - Returns `Some(OwnedLeaderGuard)` if followers/admin ops arrived while
    ///   this leader was executing, transferring leadership for async draining.
    #[inline(always)]
    pub(crate) fn finish(mut self) -> Option<OwnedLeaderGuard> {
        let slots = self.owned_slots;
        self.owned_slots = 0;
        self.active = false;
        let prev = self
            .stream
            .writer_cell
            .in_flight
            .fetch_sub(slots, Ordering::Release);
        if prev > slots {
            Some(OwnedLeaderGuard {
                stream: Arc::clone(self.stream),
                owned_slots: 0,
                active: true,
                recovering: false,
            })
        } else {
            None
        }
    }

    /// Upgrade this stack-local guard into a `Send` [`OwnedLeaderGuard`] while
    /// retaining `owned_slots` (used when extent rollover or tick seal must
    /// proceed after dropping a `!Send` papaya pin guard).
    #[inline]
    pub(crate) fn into_owned(mut self) -> OwnedLeaderGuard {
        let slots = self.owned_slots;
        self.owned_slots = 0;
        self.active = false;
        OwnedLeaderGuard {
            stream: Arc::clone(self.stream),
            owned_slots: slots,
            active: true,
            recovering: false,
        }
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let slots = self.owned_slots;
        self.owned_slots = 0;
        if slots > 0 {
            let prev = self
                .stream
                .writer_cell
                .in_flight
                .fetch_sub(slots, Ordering::Release);
            if prev <= slots {
                return;
            }
        } else if self.stream.writer_cell.in_flight.load(Ordering::Acquire) == 0 {
            return;
        }
        // Abnormal drop (e.g., panic unwind inside `with_state_mut`) while
        // followers/admin ops remain counted in `in_flight`: transfer
        // leadership to recovery so the stream never wedges (PL-001).
        recover_abandoned_leadership(Arc::clone(self.stream), false);
    }
}

/// Owned, `Send` exclusive leadership guard over an `Arc<Stream>`.
///
/// Safe to hold across `.await` points because `&mut StreamWriterState` is only
/// ever borrowed inside synchronous [`Self::with_state_mut`] closures.
///
/// If an async caller is cancelled mid-drain (e.g., `JoinSet::abort_all`),
/// [`Drop`] releases `owned_slots` and delegates remaining queued work to
/// [`recover_abandoned_leadership`] (running the real store drainer if the
/// store is still alive, or failing every queued item explicitly).
pub(crate) struct OwnedLeaderGuard {
    stream: Arc<Stream>,
    owned_slots: u64,
    active: bool,
    recovering: bool,
}

impl OwnedLeaderGuard {
    fn new_recovery(stream: Arc<Stream>) -> Self {
        Self {
            stream,
            owned_slots: 0,
            active: true,
            recovering: true,
        }
    }

    #[inline(always)]
    pub(crate) fn stream(&self) -> &Arc<Stream> {
        &self.stream
    }

    /// Access `&mut StreamWriterState` synchronously under exclusive leadership.
    #[inline(always)]
    pub(crate) fn with_state_mut<R>(&mut self, f: impl FnOnce(&mut StreamWriterState) -> R) -> R {
        debug_assert!(self.active);
        // SAFETY: `self` owns exclusive `in_flight` leadership on `self.stream`.
        unsafe { self.stream.writer_cell.with_state_mut_unchecked(f) }
    }

    /// Decrement `owned_slots` after finishing the leader's own operation.
    ///
    /// Returns `true` if followers/admin ops remain (`in_flight > 0`) and the
    /// caller must proceed to drain them; returns `false` if leadership has
    /// cleanly ended (`in_flight == 0`).
    #[inline]
    pub(crate) fn release_own_slots(&mut self) -> bool {
        debug_assert!(self.active);
        let slots = self.owned_slots;
        self.owned_slots = 0;
        if slots == 0 {
            return self.stream.writer_cell.in_flight.load(Ordering::Acquire) > 0;
        }
        let prev = self
            .stream
            .writer_cell
            .in_flight
            .fetch_sub(slots, Ordering::Release);
        if prev > slots {
            true
        } else {
            self.active = false;
            false
        }
    }

    /// Decrement `processed` drained items from `in_flight`.
    ///
    /// Returns `true` when `in_flight` reaches `0` (drain loop complete and
    /// leadership released); returns `false` when more followers arrived.
    #[inline]
    pub(crate) fn complete_drained(&mut self, processed: u64) -> bool {
        debug_assert!(self.active);
        let prev = self
            .stream
            .writer_cell
            .in_flight
            .fetch_sub(processed, Ordering::Release);
        if prev <= processed {
            self.active = false;
            true
        } else {
            false
        }
    }

    /// Mark leadership finished when `in_flight` is observed at `0`.
    #[inline]
    pub(crate) fn disarm_idle(&mut self) {
        debug_assert_eq!(self.owned_slots, 0);
        debug_assert_eq!(self.stream.writer_cell.in_flight.load(Ordering::Acquire), 0);
        self.active = false;
    }

    /// Test helper: assume leader ownership over an already-populated `in_flight`
    /// counter (where the test manually set `in_flight = N` and enqueued `N` jobs).
    #[cfg(test)]
    pub(crate) fn from_existing_for_test(stream: Arc<Stream>) -> Self {
        debug_assert!(stream.writer_cell.in_flight.load(Ordering::Acquire) > 0);
        Self {
            stream,
            owned_slots: 0,
            active: true,
            recovering: false,
        }
    }
}

impl Drop for OwnedLeaderGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let slots = self.owned_slots;
        self.owned_slots = 0;
        if slots > 0 {
            let prev = self
                .stream
                .writer_cell
                .in_flight
                .fetch_sub(slots, Ordering::Release);
            if prev <= slots {
                return;
            }
        } else if self.stream.writer_cell.in_flight.load(Ordering::Acquire) == 0 {
            return;
        }

        recover_abandoned_leadership(Arc::clone(&self.stream), self.recovering);
    }
}

/// Recover exclusive leadership after a `LeaderGuard` or `OwnedLeaderGuard` is
/// dropped abnormally while `in_flight > 0` (PL-001 / PL-002).
///
/// 1. When the owning `ExtentNodeStore` is still alive and a Tokio runtime is
///    available (and we are not already unwinding a recovery drainer), spawns a
///    task that executes the real `drain_follower_jobs_on_stream` so queued
///    appends, forwards, and admin ops complete normally without loss.
/// 2. Otherwise (store already dropped, non-Tokio context, or recovery itself
///    panicked/aborted), drains `admin_rx` and `job_rx` back to `in_flight == 0`
///    while replying with explicit errors on every queued item so clients never
///    hang silently and admin waiters never panic.
fn recover_abandoned_leadership(stream: Arc<Stream>, already_recovering: bool) {
    if !already_recovering
        && let Ok(handle) = Handle::try_current()
        && let Some(store) = stream.recovery_store()
    {
        let guard = OwnedLeaderGuard::new_recovery(Arc::clone(&stream));
        handle.spawn(async move {
            let sid = stream.id;
            let seals = store.drain_follower_jobs_on_stream(guard);
            for outcome in &seals {
                store.dispatch_seal_outcome(sid, outcome);
            }
        });
        return;
    }

    fail_abandoned_queue(stream);
}

fn fail_abandoned_admin_op(stream_id: common::types::StreamId, op: StreamOps) {
    const MSG: &str = "stream leader cancelled or panicked";
    match op {
        StreamOps::SealPrepare {
            request_id, reply, ..
        } => {
            let _ = reply.send(Frame::seal_extent_node_resp_error(
                request_id,
                stream_id,
                ErrorCode::InternalError,
                MSG,
            ));
        }
        StreamOps::SealCommit {
            request_id, reply, ..
        } => {
            let _ = reply.send(Frame::seal_extent_node_resp_error(
                request_id,
                stream_id,
                ErrorCode::InternalError,
                MSG,
            ));
        }
        StreamOps::RegisterExtent {
            request_id,
            extent_id,
            reply,
            ..
        } => {
            let _ = reply.send(Frame::register_extent_ack_error(
                request_id,
                stream_id,
                extent_id,
                ErrorCode::InternalError,
                MSG,
            ));
        }
        // Internal `StreamOps` drop their oneshot sender cleanly; `submit_stream_op_inline`
        // converts `Err(RecvError)` into `None` without panicking.
        StreamOps::FenceStaleEpoch { .. }
        | StreamOps::Delete { .. }
        | StreamOps::MarkExtentFlushed { .. }
        | StreamOps::ResumeDeferredSuccessor { .. }
        | StreamOps::ReleaseSpares { .. }
        | StreamOps::EvictExpiredFlushed { .. }
        | StreamOps::CaptureProducerSnapshot { .. }
        | StreamOps::ShutdownSealStandalone { .. }
        | StreamOps::ShutdownSealReplicated { .. }
        | StreamOps::JournalReclaim { .. } => {}
    }
}

fn fail_abandoned_job(job: StreamJob) {
    const MSG: &str = "stream leader cancelled or panicked";
    match job {
        StreamJob::Append(aj) => {
            if let Some(ref tx) = aj.response_tx {
                let err = Frame::append_ack_error(
                    aj.request_id,
                    aj.stream_id,
                    aj.epoch,
                    ExtentId(0),
                    ErrorCode::InternalError,
                    MSG,
                );
                let _ = tx.try_send(err);
            }
        }
        StreamJob::Forward(fwd) => match fwd {
            ForwardJob::Single { reply, .. }
            | ForwardJob::Batch { reply, .. }
            | ForwardJob::BatchFrame { reply, .. } => {
                let _ = reply.send(None);
            }
            ForwardJob::Flushed { frame, reply } => {
                let err = Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    MSG,
                    frame.extent_id(),
                );
                let _ = reply.send(err);
            }
            ForwardJob::InitExtent { .. } | ForwardJob::Checksum { .. } => {}
        },
    }
}

fn fail_abandoned_queue(stream: Arc<Stream>) {
    if let Ok(handle) = Handle::try_current() {
        handle.spawn(async move {
            let mut spins = 0u32;
            loop {
                let mut drained = 0u64;
                while let Ok(op) = stream.admin_rx().try_recv() {
                    fail_abandoned_admin_op(stream.id, op);
                    drained += 1;
                }
                while let Ok(job) = stream.job_rx().try_recv() {
                    fail_abandoned_job(job);
                    drained += 1;
                }
                if drained > 0 {
                    spins = 0;
                    let prev = stream
                        .writer_cell
                        .in_flight
                        .fetch_sub(drained, Ordering::Release);
                    if prev <= drained {
                        break;
                    }
                } else if stream.writer_cell.in_flight.load(Ordering::Acquire) == 0 {
                    break;
                } else {
                    // Follower reserved a slot (`in_flight`) but has not pushed yet.
                    // Stay on this worker and retry (`tokio::task::yield_now` defers
                    // its waker until the worker parks, and a busy worker never
                    // parks). Back off to an OS thread yield if preempted.
                    spins = spins.saturating_add(1);
                    if spins < 64 {
                        std::hint::spin_loop();
                    } else {
                        std::thread::yield_now();
                    }
                }
            }
        });
    } else {
        // Synchronous fallback when no Tokio runtime is active (e.g., non-async tests).
        loop {
            let mut drained = 0u64;
            while let Ok(op) = stream.admin_rx().try_recv() {
                fail_abandoned_admin_op(stream.id, op);
                drained += 1;
            }
            while let Ok(job) = stream.job_rx().try_recv() {
                fail_abandoned_job(job);
                drained += 1;
            }
            if drained > 0 {
                let prev = stream
                    .writer_cell
                    .in_flight
                    .fetch_sub(drained, Ordering::Release);
                if prev <= drained {
                    break;
                }
            } else if stream.writer_cell.in_flight.load(Ordering::Acquire) == 0 {
                break;
            } else {
                std::thread::yield_now();
            }
        }
    }
}

#[cfg(test)]
#[path = "pipeline_tests.rs"]
mod tests;

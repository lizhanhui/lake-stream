//! Standalone high-QD Linux `io_uring` circular ring-buffer journal crate for
//! `StorageClass::JournalS3`.
//!
//! Designed with a strict dependency boundary so `components/journal` has zero
//! knowledge of `ExtentNodeStore`, `Stream`, `AckQueue`, Tokio networking, or S3.
//! Callers supply a [`CompletionSink`] invoked by the dedicated reactor thread
//! whenever the contiguous durable LSN watermark advances.

mod aligned_buf;
pub mod error;
pub mod format;
mod portable_engine;
pub mod replay;
mod tracker;
#[cfg(target_os = "linux")]
mod uring_engine;

#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use common::types::{Epoch, ExtentId, StreamId};
use crossbeam_channel::Sender;

pub use error::JournalError;
pub use format::{
    BATCH_HEADER_SIZE, BLOCK_SIZE, JournalRecord, MAX_JOURNAL_BATCH_BYTES, MIN_RING_DATA_BYTES,
    RING_DATA_OFFSET,
};
pub use replay::ReplayedBatch;
use tracker::ExtentPinTracker;

/// Runtime configuration for [`JournalEngine`].
#[derive(Debug, Clone)]
pub struct JournalConfig {
    /// Path to a raw block device (e.g., `/dev/nvme1n1`) or preallocated file.
    pub path: PathBuf,
    /// Target file size in bytes (rounded down to 4 KiB). `0` uses the full size of
    /// an existing block device or file.
    pub size_bytes: u64,
    /// Maximum concurrent in-flight `io_uring` `WriteFixed` operations (default: `64`).
    pub io_depth: usize,
    /// Maximum 4 KiB-aligned group-commit batch buffer size in bytes (default: `1028 KiB`).
    pub max_batch_bytes: usize,
    /// Prefer `O_DIRECT` (falls back automatically on filesystems like `tmpfs`).
    pub direct_io: bool,
    /// Ring utilization fraction (`0.0..=0.95`) at which the reactor proactively
    /// triggers [`CompletionSink::on_reclaim_needed`] for the oldest pinned extents
    /// so they seal and flush to S3 before `write_index` wraps onto `tail_lsn`.
    /// Default: `0.80` (80%).
    pub reclaim_high_watermark_ratio: f64,
    /// Force the non-`RWF_DSYNC` linked-`Fsync(DATASYNC)` fallback path even when
    /// the kernel supports `RWF_DSYNC` (used for testing). Default: `false`.
    pub force_disable_rwf_dsync: bool,
    /// Force the portable `pwrite` + `fdatasync` reactor even on Linux hosts with
    /// `io_uring` support (used for testing or restricted environments). Default: `false`.
    pub force_portable_engine: bool,
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::new(),
            size_bytes: 10 * 1024 * 1024 * 1024, // 10 GiB
            io_depth: 64,
            max_batch_bytes: common::config::DEFAULT_JOURNAL_MAX_BATCH_BYTES,
            direct_io: true,
            reclaim_high_watermark_ratio: 0.80,
            force_disable_rwf_dsync: false,
            force_portable_engine: false,
        }
    }
}

/// Callback implemented by `extent-node` to bridge durable journal completions
/// back into `AckQueue::update_journal_durable` without coupling `journal` to `extent-node`.
pub trait CompletionSink: Send + Sync + 'static {
    /// Called by the journal reactor thread once all batches up to and including
    /// `(stream_id, epoch, extent_id, max_offset)` are contiguously durable on media.
    fn on_stream_durable(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        max_offset: u64,
    );

    /// Initial creation only, after the containing batch joins the durable prefix.
    fn on_init_durable(&self, _stream_id: StreamId, _epoch: Epoch, _extent_id: ExtentId) {}

    /// Called if the backing disk reports a fatal I/O error.
    fn on_fatal_io_error(&self, message: &str);

    /// Called non-blockingly by the reactor when ring utilization reaches the
    /// high watermark (`reclaim_high_watermark_ratio`), listing the oldest pinned
    /// `(StreamId, ExtentId)` extents that should be sealed and flushed to S3 so
    /// `tail_lsn` can advance before the ring wraps.
    fn on_reclaim_needed(&self, _extents: &[(StreamId, ExtentId)]) {}
}

/// Lock-free journal statistics scraped by `ExtentNode` Prometheus/OTLP metrics.
#[derive(Debug, Default)]
pub struct JournalStats {
    pub writes_total: AtomicU64,
    pub bytes_written_total: AtomicU64,
    pub batches_total: AtomicU64,
    pub inflight_io: AtomicU64,
    pub used_bytes: AtomicU64,
    pub capacity_bytes: AtomicU64,
    pub sync_duration_us_sum: AtomicU64,
    pub sync_duration_us_max: AtomicU64,
    pub reclaim_triggers_total: AtomicU64,
    pub relocated_markers_total: AtomicU64,
}

impl JournalStats {
    #[inline]
    pub(crate) fn record_sync_us(&self, us: u64) {
        self.sync_duration_us_sum.fetch_add(us, Ordering::Relaxed);
        self.sync_duration_us_max.fetch_max(us, Ordering::Relaxed);
    }
}

/// A retire command also covers earlier records still waiting to be packed.
/// Dropping these here prevents a pending seal/initializer from recreating a
/// pin after the metadata or delete acknowledgement has retired it.
fn retire_pending(
    queue: &mut std::collections::VecDeque<(JournalRecord, u64)>,
    queued_bytes: &AtomicU64,
    sid: StreamId,
    eid: Option<ExtentId>,
) {
    let mut released = 0;
    queue.retain(|(rec, reserved)| {
        let (stream, extent) = rec.stream_extent();
        if stream == sid && eid.is_none_or(|id| id == extent) {
            released += reserved;
            false
        } else {
            true
        }
    });
    if released != 0 {
        queued_bytes.fetch_sub(released, Ordering::AcqRel);
    }
}

pub(crate) enum EngineCmd {
    Submit {
        record: JournalRecord,
        reserved_bytes: u64,
    },
    UnpinExtent {
        stream_id: StreamId,
        extent_id: ExtentId,
    },
    UnpinStream {
        stream_id: StreamId,
    },
    TriggerReclaim,
    FlushSync(Sender<Result<(), String>>),
    Shutdown(Sender<()>),
}

/// RAII reservation of `queued_bytes` acquired before RAM mutation so concurrent
/// Primary appends cannot race past `check_writable` and fail in `submit()`.
/// Dropping without calling [`JournalEngine::submit_reserved_batch`] releases the
/// reserved bytes automatically.
pub struct JournalReservation<'a> {
    engine: &'a JournalEngine,
    reserved_bytes: u64,
}

impl<'a> JournalReservation<'a> {
    /// Combine two reservations against the same engine into one RAII handle.
    #[inline]
    pub fn merge(&mut self, mut other: Self) {
        debug_assert!(std::ptr::eq(self.engine, other.engine));
        self.reserved_bytes = self.reserved_bytes.saturating_add(other.reserved_bytes);
        other.reserved_bytes = 0;
    }
}

impl Drop for JournalReservation<'_> {
    fn drop(&mut self) {
        if self.reserved_bytes > 0 {
            self.engine
                .queued_bytes
                .fetch_sub(self.reserved_bytes, Ordering::AcqRel);
            self.reserved_bytes = 0;
        }
    }
}

/// Handle to the running ring-buffer journal reactor thread.
pub struct JournalEngine {
    tx: Sender<EngineCmd>,
    #[cfg(target_os = "linux")]
    wakeup: Option<Arc<uring_engine::ReactorWakeup>>,
    stats: Arc<JournalStats>,
    impaired: Arc<AtomicBool>,
    ring_data_bytes: u64,
    max_batch_bytes: usize,
    tail_lsn: Arc<AtomicU64>,
    head_lsn: Arc<AtomicU64>,
    queued_bytes: Arc<AtomicU64>,
    direct_io: bool,
    reactor_handle: Mutex<Option<JoinHandle<()>>>,
}

impl JournalEngine {
    /// Open (or initialize) the journal device/file, replay all valid batches since
    /// the last superblock `tail_lsn`, restore per-extent pins, and start the
    /// dedicated `io_uring` (Linux) or portable fallback reactor thread.
    pub fn open_and_replay<C: CompletionSink>(
        config: JournalConfig,
        sink: Arc<C>,
    ) -> Result<(Self, Vec<ReplayedBatch>), JournalError> {
        if config.path.as_os_str().is_empty() {
            return error::InvalidConfigSnafu {
                message: "journal_path must not be empty",
            }
            .fail();
        }
        let io_depth = config.io_depth.clamp(1, 256);
        let max_batch_bytes = format::align_up_4k(config.max_batch_bytes.max(BLOCK_SIZE * 2));
        if max_batch_bytes > MAX_JOURNAL_BATCH_BYTES {
            return error::InvalidConfigSnafu {
                message: format!(
                    "journal max_batch_bytes ({max_batch_bytes}) exceeds format limit ({MAX_JOURNAL_BATCH_BYTES})"
                ),
            }
            .fail();
        }

        let dev = replay::open_device(&config.path, config.size_bytes, config.direct_io)?;
        let superblock = replay::load_or_init_superblock(&dev.file, dev.ring_data_bytes)?;
        let outcome = replay::scan_from_tail(&dev.file, superblock, max_batch_bytes)?;

        // Restore per-extent LSN pins for every recovered batch so ring tail cannot
        // overwrite recovered data before `ExtentNode` flushes or truncates it.
        let mut tracker = ExtentPinTracker::new();
        for batch in &outcome.batches {
            for rec in &batch.records {
                tracker.record(rec, batch.batch_lsn, batch.end_lsn);
            }
            tracker.commit_copies(batch.end_lsn);
        }

        let ring_data_bytes = outcome.superblock.ring_data_bytes;
        let tail_lsn = Arc::new(AtomicU64::new(outcome.superblock.tail_lsn));
        let head_lsn = Arc::new(AtomicU64::new(outcome.next_write_lsn));
        let queued_bytes = Arc::new(AtomicU64::new(0));
        let reclaim_high_watermark_ratio = config.reclaim_high_watermark_ratio.clamp(0.10, 0.95);
        let impaired = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(JournalStats::default());
        stats
            .capacity_bytes
            .store(ring_data_bytes, Ordering::Relaxed);
        stats.used_bytes.store(
            outcome
                .next_write_lsn
                .saturating_sub(outcome.superblock.tail_lsn),
            Ordering::Relaxed,
        );

        let (tx, rx) = crossbeam_channel::unbounded();

        #[cfg(target_os = "linux")]
        let (wakeup, handle) = {
            let prepared = if config.force_portable_engine {
                None
            } else {
                uring_engine::PreparedUring::probe(
                    &dev.file,
                    &outcome.superblock,
                    io_depth,
                    max_batch_bytes,
                    config.force_disable_rwf_dsync,
                )
            };
            if let Some(prepared) = prepared {
                let wakeup = Arc::new(uring_engine::ReactorWakeup::new()?);
                let handle = uring_engine::spawn_uring_reactor(
                    prepared,
                    uring_engine::UringInitParams {
                        file: dev.file,
                        superblock: outcome.superblock,
                        next_write_lsn: outcome.next_write_lsn,
                        io_depth,
                        max_batch_bytes,
                        reclaim_high_watermark_ratio,
                        tracker,
                        rx,
                        wakeup: Arc::clone(&wakeup),
                        sink,
                        stats: Arc::clone(&stats),
                        impaired: Arc::clone(&impaired),
                        tail_lsn_atomic: Arc::clone(&tail_lsn),
                        head_lsn_atomic: Arc::clone(&head_lsn),
                        queued_bytes_atomic: Arc::clone(&queued_bytes),
                    },
                )?;
                (Some(wakeup), handle)
            } else {
                let handle =
                    portable_engine::spawn_portable_reactor(portable_engine::PortableInitParams {
                        file: dev.file,
                        superblock: outcome.superblock,
                        next_write_lsn: outcome.next_write_lsn,
                        max_batch_bytes,
                        reclaim_high_watermark_ratio,
                        tracker,
                        rx,
                        sink,
                        stats: Arc::clone(&stats),
                        impaired: Arc::clone(&impaired),
                        tail_lsn_atomic: Arc::clone(&tail_lsn),
                        head_lsn_atomic: Arc::clone(&head_lsn),
                        queued_bytes_atomic: Arc::clone(&queued_bytes),
                    })?;
                (None, handle)
            }
        };

        #[cfg(not(target_os = "linux"))]
        let handle = {
            let _ = (io_depth, config.force_portable_engine);
            portable_engine::spawn_portable_reactor(portable_engine::PortableInitParams {
                file: dev.file,
                superblock: outcome.superblock,
                next_write_lsn: outcome.next_write_lsn,
                max_batch_bytes,
                reclaim_high_watermark_ratio,
                tracker,
                rx,
                sink,
                stats: Arc::clone(&stats),
                impaired: Arc::clone(&impaired),
                tail_lsn_atomic: Arc::clone(&tail_lsn),
                head_lsn_atomic: Arc::clone(&head_lsn),
                queued_bytes_atomic: Arc::clone(&queued_bytes),
            })?
        };

        let engine = Self {
            tx,
            #[cfg(target_os = "linux")]
            wakeup,
            stats,
            impaired,
            ring_data_bytes,
            max_batch_bytes,
            tail_lsn,
            head_lsn,
            queued_bytes,
            direct_io: dev.direct_io,
            reactor_handle: Mutex::new(Some(handle)),
        };

        Ok((engine, outcome.batches))
    }

    #[inline]
    fn wake_reactor(&self) {
        #[cfg(target_os = "linux")]
        if let Some(ref w) = self.wakeup {
            w.wake();
        }
    }

    /// Whether `O_DIRECT` is active on the underlying journal descriptor.
    #[inline]
    pub fn is_direct_io(&self) -> bool {
        self.direct_io
    }

    /// Whether a fatal disk I/O error has impaired this journal.
    #[inline]
    pub fn is_impaired(&self) -> bool {
        self.impaired.load(Ordering::Acquire)
    }

    /// Lock-free journal statistics handle.
    #[inline]
    pub fn stats(&self) -> &Arc<JournalStats> {
        &self.stats
    }

    /// Usable ring-buffer data capacity in bytes.
    #[inline]
    pub fn capacity_bytes(&self) -> u64 {
        self.ring_data_bytes
    }

    /// Ring-buffer utilization ratio in `[0.0, 1.0]`.
    #[inline]
    pub fn utilization_ratio(&self) -> f64 {
        if self.ring_data_bytes == 0 {
            return 0.0;
        }
        let used = self
            .head_lsn
            .load(Ordering::Acquire)
            .saturating_sub(self.tail_lsn.load(Ordering::Acquire));
        (used as f64 / self.ring_data_bytes as f64).min(1.0)
    }

    /// Fast fail-closed admission check called by Primary append paths *before*
    /// mutating the RAM arena, ensuring `RingFull` / impaired disk never advances
    /// offsets in RAM without a durable journal slot.
    /// Maximum serialized byte length of a single [`JournalRecord`] that fits
    /// inside one `max_batch_bytes` DMA buffer (`max_batch_bytes - BATCH_HEADER_SIZE`).
    #[inline]
    pub fn max_record_encoded_bytes(&self) -> usize {
        self.max_batch_bytes.saturating_sub(BATCH_HEADER_SIZE)
    }

    /// Atomically reserve capacity in `queued_bytes` for one or more journal records
    /// whose total serialized size is `total_encoded_bytes` (with the largest single
    /// record no bigger than `max_single_record_bytes`).
    ///
    /// Callers hold the returned [`JournalReservation`] while mutating RAM, then hand
    /// it to [`Self::submit_reserved_batch`]. If the caller returns early without
    /// submitting, `Drop` releases the reserved bytes.
    pub fn reserve(
        &self,
        total_encoded_bytes: usize,
        max_single_record_bytes: usize,
    ) -> Result<JournalReservation<'_>, JournalError> {
        if self.is_impaired() {
            return error::ReactorClosedSnafu {
                message: "journal engine is impaired by a prior disk I/O error",
            }
            .fail();
        }
        let max_payload = self.max_record_encoded_bytes();
        if max_single_record_bytes > max_payload {
            return error::RecordTooLargeSnafu {
                record_bytes: max_single_record_bytes,
                max_bytes: max_payload,
            }
            .fail();
        }
        let needed = format::align_up_4k(BATCH_HEADER_SIZE + total_encoded_bytes) as u64;
        // PadWrap plus one dedicated marker-cleaning block. Application
        // batches cannot consume the last block even under queue pressure.
        let safety_needed = needed.saturating_add(self.max_batch_bytes as u64 + BLOCK_SIZE as u64);
        let reserve_bytes = needed;

        loop {
            let head = self.head_lsn.load(Ordering::Acquire);
            let persisted_tail = self.tail_lsn.load(Ordering::Acquire);
            let queued = self.queued_bytes.load(Ordering::Acquire);
            let used = head.saturating_sub(persisted_tail).saturating_add(queued);
            if used.saturating_add(safety_needed) > self.ring_data_bytes {
                let _ = self.tx.try_send(EngineCmd::TriggerReclaim);
                self.wake_reactor();
                return error::RingFullSnafu {
                    used_bytes: used,
                    capacity_bytes: self.ring_data_bytes,
                    needed_bytes: needed,
                }
                .fail();
            }
            if self
                .queued_bytes
                .compare_exchange_weak(
                    queued,
                    queued.saturating_add(reserve_bytes),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return Ok(JournalReservation {
                    engine: self,
                    reserved_bytes: reserve_bytes,
                });
            }
        }
    }

    /// Fast fail-closed admission check verifying that the ring buffer has room
    /// for `approx_payload_bytes` (plus worst-case `AppendEntries`
    /// metadata) without holding a reservation. Prefer [`Self::reserve`] when
    /// mutating RAM before calling [`Self::submit_reserved_batch`].
    pub fn check_writable(&self, approx_payload_bytes: usize) -> Result<(), JournalError> {
        let est_single = JournalRecord::append_entries_encoded_len(approx_payload_bytes, 1);
        let _res = self.reserve(est_single, est_single)?;
        Ok(())
    }

    /// Submit a sequence of Primary journal records backed by an existing
    /// [`JournalReservation`] acquired before RAM mutation.
    ///
    /// Transfers the reserved `queued_bytes` budget directly to the reactor without
    /// racing another admission check. Fails only if the reactor is impaired/closed
    /// or a record exceeds `max_record_encoded_bytes()`.
    pub fn submit_reserved_batch(
        &self,
        mut reservation: JournalReservation<'_>,
        records: impl IntoIterator<Item = JournalRecord>,
    ) -> Result<(), JournalError> {
        if self.is_impaired() {
            return error::ReactorClosedSnafu {
                message: "journal engine is impaired by a prior disk I/O error",
            }
            .fail();
        }
        let max_payload = self.max_record_encoded_bytes();
        let recs: Vec<JournalRecord> = records.into_iter().collect();
        if recs.is_empty() {
            return Ok(());
        }
        for rec in &recs {
            let rec_len = rec.encoded_len();
            if rec_len > max_payload {
                return error::RecordTooLargeSnafu {
                    record_bytes: rec_len,
                    max_bytes: max_payload,
                }
                .fail();
            }
        }

        let mut remaining_reserved = reservation.reserved_bytes;
        let last_idx = recs.len() - 1;
        for (idx, record) in recs.into_iter().enumerate() {
            let share = if idx == last_idx {
                remaining_reserved
            } else {
                let s = (record.encoded_len() as u64).min(remaining_reserved);
                remaining_reserved -= s;
                s
            };
            if self
                .tx
                .send(EngineCmd::Submit {
                    record,
                    reserved_bytes: share,
                })
                .is_err()
            {
                reservation.reserved_bytes = remaining_reserved.saturating_add(share);
                return error::ReactorClosedSnafu {
                    message: "journal reactor channel closed",
                }
                .fail();
            }
            if idx == last_idx {
                remaining_reserved = 0;
            }
        }
        reservation.reserved_bytes = 0;
        self.wake_reactor();
        Ok(())
    }

    /// Submit a single Primary journal record non-blockingly to the reactor.
    ///
    /// Atomically reserves capacity in `queued_bytes` before enqueueing so a full
    /// ring buffer returns `JournalError::RingFull` immediately without risking
    /// overwriting un-flushed data.
    pub fn submit(&self, record: JournalRecord) -> Result<(), JournalError> {
        let rec_len = record.encoded_len();
        let reservation = self.reserve(rec_len, rec_len)?;
        self.submit_reserved_batch(reservation, std::iter::once(record))
    }

    /// Unpin a flushed/obsolete `(stream_id, extent_id)` so ring-buffer tail space
    /// can be reclaimed and checkpointed to the ping-pong superblock.
    pub fn unpin_extent(&self, stream_id: StreamId, extent_id: ExtentId) {
        if self
            .tx
            .send(EngineCmd::UnpinExtent {
                stream_id,
                extent_id,
            })
            .is_ok()
        {
            self.wake_reactor();
        }
    }

    /// Unpin all extents belonging to `stream_id` (e.g., on `DeleteStream` or truncation).
    pub fn unpin_stream(&self, stream_id: StreamId) {
        if self.tx.send(EngineCmd::UnpinStream { stream_id }).is_ok() {
            self.wake_reactor();
        }
    }

    /// Block until all previously submitted records are durably on disk.
    pub fn flush_sync(&self) -> Result<(), JournalError> {
        let (reply_tx, reply_rx) = crossbeam_channel::bounded(1);
        self.tx.send(EngineCmd::FlushSync(reply_tx)).map_err(|_| {
            error::ReactorClosedSnafu {
                message: "journal reactor channel closed",
            }
            .build()
        })?;
        self.wake_reactor();
        match reply_rx.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(message)) => error::ReactorClosedSnafu { message }.fail(),
            Err(_) => error::ReactorClosedSnafu {
                message: "journal reactor dropped before flush_sync completed",
            }
            .fail(),
        }
    }

    /// Gracefully drain all queued writes, persist the latest superblock, and stop
    /// the reactor thread. Safe to call multiple times.
    pub fn shutdown(&self) {
        let handle_opt = self.reactor_handle.lock().unwrap().take();
        if let Some(handle) = handle_opt {
            let (ack_tx, ack_rx) = crossbeam_channel::bounded(1);
            if self.tx.send(EngineCmd::Shutdown(ack_tx)).is_ok() {
                self.wake_reactor();
                let _ = ack_rx.recv();
            }
            let _ = handle.join();
        }
    }
}

impl Drop for JournalEngine {
    fn drop(&mut self) {
        self.shutdown();
    }
}

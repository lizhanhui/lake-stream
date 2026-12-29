//! Linux high-QD `io_uring` group-commit ring-buffer reactor (`en-journal-uring`).
//!
//! Uses registered fixed DMA buffers (`WriteFixed` + `O_DIRECT` + `RWF_DSYNC`) and
//! an `eventfd` `PollAdd` wakeup so up to `io_depth` (`64`) writes run concurrently
//! across NVMe/EBS hardware queues with zero busy-spinning when idle and zero
//! artificial linger latency at `QD = 1`.

#![cfg(target_os = "linux")]

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use common::types::{Epoch, ExtentId, StreamId};
use crossbeam_channel::Receiver;
use io_uring::{IoUring, Probe, opcode, squeue, types};
use log::{error, info, warn};
use quanta::Instant;
use smallvec::SmallVec;

use crate::aligned_buf::AlignedBuf;
use crate::error::JournalError;
use crate::format::{
    BATCH_HEADER_SIZE, BATCH_MAGIC, BLOCK_SIZE, BatchHeader, JournalRecord, PAD_WRAP_MAGIC,
    RING_DATA_OFFSET, Superblock, align_up_4k, crc32c_checksum,
};
use crate::tracker::{ExtentPinTracker, MARKERS_PER_BLOCK};
use crate::{CompletionSink, EngineCmd, JournalStats};

const EVENTFD_USER_DATA: u64 = u64::MAX;
const SUPERBLOCK_WRITE_UD: u64 = u64::MAX - 1;
const SUPERBLOCK_FSYNC_UD: u64 = u64::MAX - 2;
const PAD_WRAP_FLAG: u64 = 1u64 << 62;
const FSYNC_FLAG: u64 = 1u64 << 61;
const PAD_LSN_MASK: u64 = (1u64 << 61) - 1;
const SUPERBLOCK_CHECKPOINT_DELTA_BYTES: u64 = 4 * 1024 * 1024; // 4 MiB
const RECLAIM_NORMAL_COOLDOWN: Duration = Duration::from_secs(2);
const RECLAIM_URGENT_COOLDOWN: Duration = Duration::from_millis(200);
const RECLAIM_MAX_PER_WAVE: usize = 32;
const RING_FULL_WARN_INTERVAL: Duration = Duration::from_secs(2);

/// Durable notification emitted to `CompletionSink` once a batch joins the
/// contiguous `durable_lsn` prefix.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DurableNotification {
    pub(crate) stream_id: StreamId,
    pub(crate) epoch: Epoch,
    pub(crate) extent_id: ExtentId,
    pub(crate) max_offset: u64,
}

struct InFlightBatch {
    batch_lsn: u64,
    end_lsn: u64,
    expected_len: usize,
    started_at: Instant,
    notifications: SmallVec<[DurableNotification; 8]>,
    sync_waiters: SmallVec<[crossbeam_channel::Sender<Result<(), String>>; 2]>,
    is_pad_wrap: bool,
    /// Set once the `WriteFixed` CQE succeeds (`!rwf_dsync_supported` waits for
    /// the linked `Fsync(DATASYNC)` CQE before advancing `durable_lsn`).
    write_ok: bool,
}

struct CompletedBatch {
    end_lsn: u64,
    notifications: SmallVec<[DurableNotification; 8]>,
    sync_waiters: SmallVec<[crossbeam_channel::Sender<Result<(), String>>; 2]>,
}

/// Signal handle paired with the reactor's `eventfd`.
pub(crate) struct ReactorWakeup {
    eventfd: RawFd,
    sleeping: AtomicBool,
}

impl ReactorWakeup {
    pub(crate) fn new() -> Result<Self, JournalError> {
        // SAFETY: creating a non-blocking CLOEXEC eventfd has no memory safety hazards.
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(snafu::IntoError::into_error(
                crate::error::IoSnafu {
                    op: "create eventfd",
                },
                std::io::Error::last_os_error(),
            ));
        }
        Ok(Self {
            eventfd: fd,
            sleeping: AtomicBool::new(false),
        })
    }

    #[inline]
    pub(crate) fn wake(&self) {
        // SeqCst forms a full Dekker barrier with the reactor's
        // `sleeping.store(true, SeqCst)` + `rx.is_empty()` check so no
        // wakeup can ever be lost due to store-buffer reordering on x86-64/ARM.
        if self.sleeping.swap(false, Ordering::SeqCst) {
            let val: u64 = 1;
            // SAFETY: `eventfd` is a valid open fd owned by `self` until Drop.
            let _ = unsafe {
                libc::write(
                    self.eventfd,
                    (&val as *const u64).cast(),
                    std::mem::size_of::<u64>(),
                )
            };
        }
    }

    fn drain_eventfd(&self) {
        let mut val: u64 = 0;
        // SAFETY: non-blocking read of 8 bytes from owned `eventfd`.
        let _ = unsafe {
            libc::read(
                self.eventfd,
                (&mut val as *mut u64).cast(),
                std::mem::size_of::<u64>(),
            )
        };
    }

    fn fd(&self) -> RawFd {
        self.eventfd
    }
}

impl Drop for ReactorWakeup {
    fn drop(&mut self) {
        // SAFETY: `self.eventfd` is owned exclusively by `ReactorWakeup`.
        unsafe {
            libc::close(self.eventfd);
        }
    }
}

pub(crate) struct UringInitParams<C: CompletionSink> {
    pub(crate) file: File,
    pub(crate) superblock: Superblock,
    pub(crate) next_write_lsn: u64,
    pub(crate) io_depth: usize,
    pub(crate) max_batch_bytes: usize,
    pub(crate) reclaim_high_watermark_ratio: f64,
    pub(crate) tracker: ExtentPinTracker,
    pub(crate) rx: Receiver<EngineCmd>,
    pub(crate) wakeup: Arc<ReactorWakeup>,
    pub(crate) sink: Arc<C>,
    pub(crate) stats: Arc<JournalStats>,
    pub(crate) impaired: Arc<AtomicBool>,
    pub(crate) tail_lsn_atomic: Arc<AtomicU64>,
    pub(crate) head_lsn_atomic: Arc<AtomicU64>,
    pub(crate) queued_bytes_atomic: Arc<AtomicU64>,
}

/// Probe whether `pwritev2(..., RWF_DSYNC)` is supported on this fd/filesystem.
fn probe_rwf_dsync(file: &File, sb: &Superblock) -> bool {
    let mut blk = AlignedBuf::new_zeroed(BLOCK_SIZE);
    sb.encode_into(&mut blk);
    let iov = libc::iovec {
        iov_base: blk.as_mut_ptr().cast(),
        iov_len: BLOCK_SIZE,
    };
    // SAFETY: valid aligned buffer and fd; rewrites the existing superblock identically.
    let rc = unsafe {
        libc::pwritev2(
            file.as_raw_fd(),
            &iov,
            1,
            sb.physical_offset() as libc::off_t,
            libc::RWF_DSYNC,
        )
    };
    rc == BLOCK_SIZE as isize
}

/// Synchronously probed `io_uring` instance + aligned DMA buffers ready to move
/// into the `en-journal-uring` reactor thread.
///
/// Field drop order matters: `ring` MUST drop before `buffers` so the kernel
/// unregisters fixed buffers before their heap allocations are freed.
pub(crate) struct PreparedUring {
    ring: IoUring,
    buffers: Vec<AlignedBuf>,
    rwf_dsync_supported: bool,
    fixed_buffers_registered: bool,
    fixed_files_registered: bool,
}

impl PreparedUring {
    /// Probe kernel `io_uring` availability, required opcodes via `io_uring::Probe`,
    /// `RWF_DSYNC` support, and fixed buffer/file registration.
    ///
    /// Returns `None` when `io_uring` is blocked (e.g., container seccomp `EPERM` /
    /// `ENOSYS`) or missing required opcodes on this kernel, allowing the caller to
    /// fall back seamlessly to [`crate::portable_engine`].
    pub(crate) fn probe(
        file: &File,
        superblock: &Superblock,
        io_depth: usize,
        max_batch_bytes: usize,
        force_disable_rwf_dsync: bool,
    ) -> Option<Self> {
        let rwf_dsync_supported = !force_disable_rwf_dsync && probe_rwf_dsync(file, superblock);
        if !rwf_dsync_supported {
            warn!(
                "RWF_DSYNC disabled or unsupported on journal backing filesystem; using io_uring write + linked Fsync(DATASYNC)"
            );
        }

        let ring_entries = ((io_depth * 3) + 16).next_power_of_two().max(64) as u32;
        let ring = match IoUring::new(ring_entries) {
            Ok(r) => r,
            Err(e) => {
                warn!(
                    "io_uring_setup failed ({e}; e.g. seccomp EPERM/ENOSYS or low memlock); \
                     falling back to portable pwrite+fdatasync journal reactor"
                );
                return None;
            }
        };

        // Probe kernel opcode support upfront via `IORING_REGISTER_PROBE`.
        // On kernels where `IORING_REGISTER_PROBE` is unavailable (e.g. Linux < 5.6
        // returning EINVAL, which also lacks `IORING_OP_WRITE`), fall back directly
        // to the portable reactor rather than assuming unsupported opcodes exist.
        let mut probe = Probe::new();
        let (supports_write_fixed, supports_write, supports_fsync, supports_poll_add) = match ring
            .submitter()
            .register_probe(&mut probe)
        {
            Ok(()) => (
                probe.is_supported(opcode::WriteFixed::CODE),
                probe.is_supported(opcode::Write::CODE),
                probe.is_supported(opcode::Fsync::CODE),
                probe.is_supported(opcode::PollAdd::CODE),
            ),
            Err(e) => {
                warn!(
                    "io_uring register_probe unavailable ({e}); cannot verify kernel opcodes safely — \
                     falling back to portable pwrite+fdatasync journal reactor"
                );
                return None;
            }
        };

        if !supports_poll_add
            || (!supports_write_fixed && !supports_write)
            || (!rwf_dsync_supported && !supports_fsync)
        {
            warn!(
                "io_uring kernel lacks required journal opcodes \
                 (poll_add={supports_poll_add}, write_fixed={supports_write_fixed}, \
                 write={supports_write}, fsync={supports_fsync}, rwf_dsync={rwf_dsync_supported}); \
                 falling back to portable pwrite+fdatasync journal reactor"
            );
            return None;
        }

        // Allocate `io_depth` data DMA buffers + 1 pad-wrap buffer + 1 superblock buffer.
        let mut buffers: Vec<AlignedBuf> = Vec::with_capacity(io_depth + 2);
        for _ in 0..io_depth {
            buffers.push(AlignedBuf::new_zeroed(max_batch_bytes));
        }
        buffers.push(AlignedBuf::new_zeroed(BLOCK_SIZE)); // pad_buf_idx
        buffers.push(AlignedBuf::new_zeroed(BLOCK_SIZE)); // sb_buf_idx

        let fixed_buffers_registered = if supports_write_fixed {
            let iovecs: Vec<libc::iovec> = buffers.iter().map(AlignedBuf::as_iovec).collect();
            // SAFETY: `buffers` lives inside `PreparedUring` and drops AFTER `ring`.
            match unsafe { ring.submitter().register_buffers(&iovecs) } {
                Ok(()) => true,
                Err(e) => {
                    if !supports_write {
                        warn!(
                            "io_uring register_buffers failed ({e}) and Write opcode is unsupported; \
                             falling back to portable pwrite+fdatasync journal reactor"
                        );
                        return None;
                    }
                    warn!(
                        "io_uring register_buffers failed ({e}; check RLIMIT_MEMLOCK / ulimit -l); \
                         falling back to io_uring Write with 4 KiB-aligned buffers"
                    );
                    false
                }
            }
        } else {
            false
        };

        let fixed_files_registered = match ring.submitter().register_files(&[file.as_raw_fd()]) {
            Ok(()) => true,
            Err(e) => {
                warn!("io_uring register_files failed ({e}); falling back to direct fd");
                false
            }
        };

        Some(Self {
            ring,
            buffers,
            rwf_dsync_supported,
            fixed_buffers_registered,
            fixed_files_registered,
        })
    }
}

pub(crate) fn spawn_uring_reactor<C: CompletionSink>(
    prepared: PreparedUring,
    params: UringInitParams<C>,
) -> Result<JoinHandle<()>, JournalError> {
    let handle = thread::Builder::new()
        .name("en-journal-uring".to_string())
        .spawn(move || {
            run_reactor(prepared, params);
        })
        .map_err(|e| {
            snafu::IntoError::into_error(
                crate::error::IoSnafu {
                    op: "spawn en-journal-uring thread",
                },
                e,
            )
        })?;
    Ok(handle)
}

fn run_reactor<C: CompletionSink>(prepared: PreparedUring, params: UringInitParams<C>) {
    let PreparedUring {
        mut ring,
        mut buffers,
        rwf_dsync_supported,
        fixed_buffers_registered,
        fixed_files_registered,
    } = prepared;

    let UringInitParams {
        file,
        mut superblock,
        mut next_write_lsn,
        io_depth,
        max_batch_bytes,
        reclaim_high_watermark_ratio,
        mut tracker,
        rx,
        wakeup,
        sink,
        stats,
        impaired,
        tail_lsn_atomic,
        head_lsn_atomic,
        queued_bytes_atomic,
    } = params;

    let ring_bytes = superblock.ring_data_bytes;
    let usable_ring_bytes = ring_bytes
        .saturating_sub(max_batch_bytes as u64 + BLOCK_SIZE as u64)
        .max(ring_bytes / 2);
    let high_watermark_bytes = (usable_ring_bytes as f64 * reclaim_high_watermark_ratio) as u64;
    let reclaim_free_target_bytes = (usable_ring_bytes as f64
        * (1.0 - reclaim_high_watermark_ratio + 0.15).clamp(0.15, 0.50))
        as u64;
    let mut durable_lsn = next_write_lsn;
    let mut persisted_tail_lsn = superblock.tail_lsn;
    let mut tail_lsn = superblock.tail_lsn;

    let pad_buf_idx = io_depth as u16;
    let sb_buf_idx = (io_depth + 1) as u16;
    let raw_fd = file.as_raw_fd();

    let mut free_slots: VecDeque<usize> = (0..io_depth).collect();
    let mut in_flight: BTreeMap<usize, InFlightBatch> = BTreeMap::new();
    let mut pad_in_flight: BTreeMap<u64, InFlightBatch> = BTreeMap::new();
    let mut completed_ooo: BTreeMap<u64, CompletedBatch> = BTreeMap::new();
    let mut pending_records: VecDeque<(JournalRecord, u64)> = VecDeque::new();
    let mut pending_sync_waiters: SmallVec<[crossbeam_channel::Sender<Result<(), String>>; 2]> =
        SmallVec::new();
    let mut sb_in_flight = false;
    let mut sb_write_ok = false;
    let mut sb_inflight_tail = persisted_tail_lsn;
    let mut sb_pending_tail: Option<u64> = None;
    let mut last_ring_full_warn: Option<Instant> = None;
    let mut eventfd_armed = false;
    let sb_checkpoint_delta =
        SUPERBLOCK_CHECKPOINT_DELTA_BYTES.min((ring_bytes / 4).max(BLOCK_SIZE as u64));
    let mut shutting_down = false;
    let mut shutdown_ack: Option<crossbeam_channel::Sender<()>> = None;

    let arm_eventfd = |ring: &mut IoUring, armed: &mut bool| {
        if *armed {
            return;
        }
        let poll_e = opcode::PollAdd::new(types::Fd(wakeup.fd()), libc::POLLIN as u32)
            .build()
            .user_data(EVENTFD_USER_DATA);
        // SAFETY: `PollAdd` holds no borrowed memory pointers.
        if unsafe { ring.submission().push(&poll_e).is_ok() } {
            *armed = true;
        }
    };

    arm_eventfd(&mut ring, &mut eventfd_armed);

    loop {
        let mut urgent = false;
        // 1. Drain all available commands from the lock-free MPSC channel.
        while let Ok(cmd) = rx.try_recv() {
            match cmd {
                EngineCmd::Submit {
                    record,
                    reserved_bytes,
                } => pending_records.push_back((record, reserved_bytes)),
                EngineCmd::UnpinExtent {
                    stream_id,
                    extent_id,
                } => {
                    crate::retire_pending(
                        &mut pending_records,
                        &queued_bytes_atomic,
                        stream_id,
                        Some(extent_id),
                    );
                    let new_tail = tracker.unpin_extent(stream_id, extent_id, durable_lsn);
                    if new_tail > tail_lsn {
                        tail_lsn = new_tail;
                        // Never expose unpersisted `tail_lsn` to admission; `tail_lsn_atomic`
                        // tracks `persisted_tail_lsn` once the superblock write+sync completes.
                        if tail_lsn.saturating_sub(persisted_tail_lsn) >= sb_checkpoint_delta
                            || next_write_lsn.saturating_sub(persisted_tail_lsn)
                                >= high_watermark_bytes
                        {
                            sb_pending_tail = Some(tail_lsn);
                        }
                    }
                }
                EngineCmd::UnpinStream { stream_id } => {
                    crate::retire_pending(
                        &mut pending_records,
                        &queued_bytes_atomic,
                        stream_id,
                        None,
                    );
                    let new_tail = tracker.unpin_stream(stream_id, durable_lsn);
                    if new_tail > tail_lsn {
                        tail_lsn = new_tail;
                        if tail_lsn.saturating_sub(persisted_tail_lsn) >= sb_checkpoint_delta
                            || next_write_lsn.saturating_sub(persisted_tail_lsn)
                                >= high_watermark_bytes
                        {
                            sb_pending_tail = Some(tail_lsn);
                        }
                    }
                }
                EngineCmd::TriggerReclaim => {
                    urgent = true;
                    if tail_lsn > persisted_tail_lsn {
                        sb_pending_tail =
                            Some(sb_pending_tail.map_or(tail_lsn, |cur| cur.max(tail_lsn)));
                    }
                    let targets = tracker.collect_reclaim_candidates(
                        next_write_lsn,
                        Instant::now(),
                        RECLAIM_URGENT_COOLDOWN,
                        RECLAIM_MAX_PER_WAVE,
                    );
                    if !targets.is_empty() {
                        stats
                            .reclaim_triggers_total
                            .fetch_add(targets.len() as u64, Ordering::Relaxed);
                        sink.on_reclaim_needed(&targets);
                    }
                }
                EngineCmd::FlushSync(reply) => {
                    if pending_records.is_empty()
                        && in_flight.is_empty()
                        && pad_in_flight.is_empty()
                        && !sb_in_flight
                        && sb_pending_tail.is_none()
                    {
                        let _ = reply.send(Ok(()));
                    } else {
                        pending_sync_waiters.push(reply);
                    }
                }
                EngineCmd::Shutdown(reply) => {
                    shutting_down = true;
                    shutdown_ack = Some(reply);
                }
            }
        }

        // If impaired by an earlier fatal I/O error, discard queued records and
        // fail sync waiters promptly so `shutdown()` never hangs.
        if impaired.load(Ordering::Acquire) {
            if !pending_records.is_empty() {
                let mut dropped = 0u64;
                while let Some((_, rb)) = pending_records.pop_front() {
                    dropped = dropped.saturating_add(rb);
                }
                if dropped > 0 {
                    queued_bytes_atomic.fetch_sub(dropped, Ordering::AcqRel);
                }
            }
            for w in pending_sync_waiters.drain(..) {
                let _ = w.send(Err("journal engine impaired by fatal I/O error".to_string()));
            }
        }

        // 2. Pack pending records into free DMA slots (pipelined group-commit).
        let mut submitted_any = false;
        let mut blocked_on_capacity_or_pad = false;
        // At most one wave per demand. No command processing between
        // choosing the markers and packing the copy in a dedicated block.
        let used = next_write_lsn.saturating_sub(persisted_tail_lsn);
        let mut cleaning = !free_slots.is_empty()
            && !impaired.load(Ordering::Acquire)
            && (urgent || (!pending_records.is_empty() && used >= high_watermark_bytes))
            && used + BLOCK_SIZE as u64 <= ring_bytes
            && tracker.prepare_copy(&mut pending_records, next_write_lsn, durable_lsn);
        while !pending_records.is_empty()
            && !free_slots.is_empty()
            && !impaired.load(Ordering::Acquire)
        {
            let slot_idx = free_slots.pop_front().unwrap();
            // Check ring headroom against `persisted_tail_lsn` (never unpersisted
            // `tail_lsn`) BEFORE popping records so we never overwrite a physical
            // slot referenced by the last durable superblock.
            let ring_off = next_write_lsn % ring_bytes;
            let first_rec_aligned =
                align_up_4k(BATCH_HEADER_SIZE + pending_records.front().unwrap().0.encoded_len());
            let mut pad_bytes_est = 0u64;
            if ring_off + (first_rec_aligned as u64) > ring_bytes {
                pad_bytes_est = ring_bytes - ring_off;
            }
            let used_now = next_write_lsn.saturating_sub(persisted_tail_lsn);
            if pad_bytes_est > 0 && !pad_in_flight.is_empty() {
                // Wait for the previous PadWrap SQE to finish before reusing `pad_buf`.
                free_slots.push_front(slot_idx);
                blocked_on_capacity_or_pad = true;
                break;
            }
            let limit = ring_bytes - if cleaning { 0 } else { BLOCK_SIZE as u64 };
            if used_now + pad_bytes_est + (first_rec_aligned as u64) > limit {
                free_slots.push_front(slot_idx);
                blocked_on_capacity_or_pad = true;
                // If unpinned tail is waiting to be persisted, flush superblock now
                // so `persisted_tail_lsn` advances and unblocks admission safely.
                if tail_lsn > persisted_tail_lsn && !sb_in_flight {
                    sb_pending_tail = Some(tail_lsn);
                }
                // Urgently notify oldest pinned extents so they seal & flush to S3.
                let now = Instant::now();
                let targets = tracker.collect_reclaim_candidates(
                    next_write_lsn,
                    now,
                    RECLAIM_URGENT_COOLDOWN,
                    RECLAIM_MAX_PER_WAVE,
                );
                if !targets.is_empty() {
                    stats
                        .reclaim_triggers_total
                        .fetch_add(targets.len() as u64, Ordering::Relaxed);
                    sink.on_reclaim_needed(&targets);
                }
                if last_ring_full_warn
                    .is_none_or(|t| now.saturating_duration_since(t) >= RING_FULL_WARN_INTERVAL)
                {
                    warn!(
                        "journal ring buffer full inside reactor (used={used_now}, cap={ring_bytes}, logical_tail={tail_lsn}, persisted_tail={persisted_tail_lsn}); awaiting superblock/unpin"
                    );
                    last_ring_full_warn = Some(now);
                }
                break;
            }

            let max_room = ring_bytes.saturating_sub(used_now + pad_bytes_est) as usize;
            let batch_cap = if cleaning {
                BLOCK_SIZE
            } else {
                max_batch_bytes.min(max_room.saturating_sub(BLOCK_SIZE))
            };
            let mut batch_cap_effective = batch_cap;
            if pad_bytes_est == 0 {
                // Keep batch within remaining contiguous bytes before physical ring end
                // unless we intentionally wrap via PadWrap.
                let contig = (ring_bytes - ring_off) as usize;
                if contig >= first_rec_aligned {
                    batch_cap_effective = batch_cap_effective.min(contig);
                }
            }

            let (data_bufs, extra_bufs) = buffers.split_at_mut(io_depth);
            let buf = &mut data_bufs[slot_idx];
            let mut payload_off = BATCH_HEADER_SIZE;
            let mut rec_count = 0u32;
            let mut notifications: SmallVec<[DurableNotification; 8]> = SmallVec::new();
            let mut marker_count = 0;

            let mut popped_reserved = 0u64;
            while let Some((front, reserved)) = pending_records.front() {
                if cleaning && *reserved != 0 {
                    break;
                }
                if matches!(front, JournalRecord::InitExtent { .. }) {
                    if marker_count == MARKERS_PER_BLOCK {
                        break;
                    }
                    marker_count += 1;
                }
                let rec_len = front.encoded_len();
                if align_up_4k(payload_off + rec_len) > batch_cap_effective {
                    if rec_count == 0 {
                        // Single record larger than max_batch_bytes — drop & report error.
                        if let Some((_, res_b)) = pending_records.pop_front() {
                            queued_bytes_atomic.fetch_sub(res_b, Ordering::AcqRel);
                        }
                        error!(
                            "journal record ({rec_len}B) exceeds max_batch_bytes ({max_batch_bytes}B)"
                        );
                    }
                    break;
                }
                let (rec, res_b) = pending_records.pop_front().unwrap();
                popped_reserved = popped_reserved.saturating_add(res_b);
                tracker.track_submission(&rec, next_write_lsn + pad_bytes_est, cleaning);
                if let JournalRecord::AppendEntries {
                    stream_id,
                    epoch,
                    extent_id,
                    max_offset,
                    ..
                } = &rec
                {
                    notifications.push(DurableNotification {
                        stream_id: *stream_id,
                        epoch: *epoch,
                        extent_id: *extent_id,
                        max_offset: *max_offset,
                    });
                }
                let written = rec.encode_into(&mut buf[payload_off..]);
                payload_off += written;
                rec_count += 1;
            }

            if cleaning {
                stats
                    .relocated_markers_total
                    .fetch_add(rec_count as u64, Ordering::Relaxed);
                cleaning = false;
            }
            if rec_count == 0 {
                free_slots.push_front(slot_idx);
                break;
            }

            let payload_bytes = payload_off - BATCH_HEADER_SIZE;
            let aligned_bytes = align_up_4k(payload_off);
            buf[payload_off..aligned_bytes].fill(0);

            // Check ring wrap-around: emit a contiguous 4 KiB PadWrap marker if needed.
            let mut pad_bytes = 0u64;
            if ring_off + (aligned_bytes as u64) > ring_bytes {
                pad_bytes = ring_bytes - ring_off;
            }

            if pad_bytes > 0 {
                let pad_lsn = next_write_lsn;
                let pad_hdr = BatchHeader {
                    magic: PAD_WRAP_MAGIC,
                    batch_lsn: pad_lsn,
                    payload_bytes: 0,
                    aligned_bytes: pad_bytes as u32,
                    record_count: 0,
                    payload_crc32c: 0,
                };
                let pad_buf = &mut extra_bufs[0];
                pad_buf.fill(0);
                pad_hdr.encode_into(pad_buf);
                let pad_phys = RING_DATA_OFFSET + (pad_lsn % ring_bytes);
                let pad_ud = PAD_WRAP_FLAG | (pad_lsn & PAD_LSN_MASK);
                let caps = WriteSqeCaps {
                    rwf_dsync_supported,
                    fixed_buffers_registered,
                    fixed_files_registered,
                };
                if let Err(e) = push_write_sqe(
                    &mut ring,
                    raw_fd,
                    WriteSqeDesc {
                        ptr: pad_buf.as_ptr(),
                        len: BLOCK_SIZE as u32,
                        buf_index: pad_buf_idx,
                        phys_offset: pad_phys,
                        write_user_data: pad_ud,
                        fsync_user_data: pad_ud | FSYNC_FLAG,
                    },
                    caps,
                ) {
                    error!("journal PadWrap SQ submission failed: {e}");
                    impaired.store(true, Ordering::Release);
                    sink.on_fatal_io_error(&format!("journal PadWrap SQ submission failed: {e}"));
                    free_slots.push_front(slot_idx);
                    break;
                }
                pad_in_flight.insert(
                    pad_ud,
                    InFlightBatch {
                        batch_lsn: pad_lsn,
                        end_lsn: pad_lsn + pad_bytes,
                        expected_len: BLOCK_SIZE,
                        started_at: Instant::now(),
                        notifications: SmallVec::new(),
                        sync_waiters: SmallVec::new(),
                        is_pad_wrap: true,
                        write_ok: false,
                    },
                );
                next_write_lsn += pad_bytes;
            }

            let batch_lsn = next_write_lsn;
            let end_lsn = batch_lsn + aligned_bytes as u64;
            let payload_crc = crc32c_checksum(&buf[BATCH_HEADER_SIZE..payload_off]);
            let hdr = BatchHeader {
                magic: BATCH_MAGIC,
                batch_lsn,
                payload_bytes: payload_bytes as u32,
                aligned_bytes: aligned_bytes as u32,
                record_count: rec_count,
                payload_crc32c: payload_crc,
            };
            hdr.encode_into(&mut buf[..BATCH_HEADER_SIZE]);

            let phys_off = RING_DATA_OFFSET + (batch_lsn % ring_bytes);
            let (raw_fd, fixed_files_registered) = common::fault_point!(
                "journal.write",
                (raw_fd, fixed_files_registered),
                (-1, false)
            );
            let write_op_name = if fixed_buffers_registered {
                "WriteFixed"
            } else {
                "Write"
            };
            if let Err(e) = push_write_sqe(
                &mut ring,
                raw_fd,
                WriteSqeDesc {
                    ptr: buf.as_ptr(),
                    len: aligned_bytes as u32,
                    buf_index: slot_idx as u16,
                    phys_offset: phys_off,
                    write_user_data: slot_idx as u64,
                    fsync_user_data: (slot_idx as u64) | FSYNC_FLAG,
                },
                WriteSqeCaps {
                    rwf_dsync_supported,
                    fixed_buffers_registered,
                    fixed_files_registered,
                },
            ) {
                error!("journal {write_op_name} SQ submission failed: {e}");
                impaired.store(true, Ordering::Release);
                sink.on_fatal_io_error(&format!(
                    "journal {write_op_name} SQ submission failed: {e}"
                ));
                free_slots.push_front(slot_idx);
                break;
            }

            let waiters = if pending_records.is_empty() {
                std::mem::take(&mut pending_sync_waiters)
            } else {
                SmallVec::new()
            };
            in_flight.insert(
                slot_idx,
                InFlightBatch {
                    batch_lsn,
                    end_lsn,
                    expected_len: aligned_bytes,
                    started_at: Instant::now(),
                    notifications,
                    sync_waiters: waiters,
                    is_pad_wrap: false,
                    write_ok: false,
                },
            );
            next_write_lsn = end_lsn;
            head_lsn_atomic.store(next_write_lsn, Ordering::Release);
            if popped_reserved > 0 {
                queued_bytes_atomic.fetch_sub(popped_reserved, Ordering::AcqRel);
            }
            let used_after = next_write_lsn.saturating_sub(persisted_tail_lsn);
            stats.used_bytes.store(used_after, Ordering::Relaxed);
            stats.batches_total.fetch_add(1, Ordering::Relaxed);
            stats
                .writes_total
                .fetch_add(rec_count as u64, Ordering::Relaxed);
            stats
                .bytes_written_total
                .fetch_add(aligned_bytes as u64, Ordering::Relaxed);
            stats.inflight_io.store(
                (in_flight.len() + pad_in_flight.len()) as u64,
                Ordering::Relaxed,
            );
            // Proactive tail reclamation: once ring usage crosses the high watermark,
            // checkpoint any unpersisted tail immediately and ask ExtentNode to seal
            // & flush the oldest pinned extents ahead of wrap.
            if used_after >= high_watermark_bytes {
                if tail_lsn > persisted_tail_lsn {
                    sb_pending_tail =
                        Some(sb_pending_tail.map_or(tail_lsn, |cur| cur.max(tail_lsn)));
                }
                let reclaim_horizon = next_write_lsn
                    .saturating_sub(usable_ring_bytes.saturating_sub(reclaim_free_target_bytes));
                let targets = tracker.collect_reclaim_candidates(
                    reclaim_horizon,
                    Instant::now(),
                    RECLAIM_NORMAL_COOLDOWN,
                    RECLAIM_MAX_PER_WAVE,
                );
                if !targets.is_empty() {
                    stats
                        .reclaim_triggers_total
                        .fetch_add(targets.len() as u64, Ordering::Relaxed);
                    sink.on_reclaim_needed(&targets);
                }
            }
            submitted_any = true;
        }

        // 3. Submit ping-pong superblock update if tail advanced cleanly.
        if !sb_in_flight
            && !impaired.load(Ordering::Acquire)
            && let Some(new_tail) = sb_pending_tail.take()
            && new_tail > persisted_tail_lsn
        {
            superblock.superblock_seq = superblock.superblock_seq.saturating_add(1);
            superblock.tail_lsn = new_tail;
            sb_inflight_tail = new_tail;
            sb_write_ok = false;
            let sb_buf = &mut buffers[sb_buf_idx as usize];
            superblock.encode_into(sb_buf);
            if let Err(e) = push_write_sqe(
                &mut ring,
                raw_fd,
                WriteSqeDesc {
                    ptr: sb_buf.as_ptr(),
                    len: BLOCK_SIZE as u32,
                    buf_index: sb_buf_idx,
                    phys_offset: superblock.physical_offset(),
                    write_user_data: SUPERBLOCK_WRITE_UD,
                    fsync_user_data: SUPERBLOCK_FSYNC_UD,
                },
                WriteSqeCaps {
                    rwf_dsync_supported,
                    fixed_buffers_registered,
                    fixed_files_registered,
                },
            ) {
                error!("journal superblock SQ submission failed: {e}");
                impaired.store(true, Ordering::Release);
                sink.on_fatal_io_error(&format!("journal superblock SQ submission failed: {e}"));
            } else {
                sb_in_flight = true;
                submitted_any = true;
            }
        }

        // 4. Clean shutdown check once all pending + in-flight writes and final superblock finish.
        if shutting_down
            && pending_records.is_empty()
            && in_flight.is_empty()
            && pad_in_flight.is_empty()
            && !sb_in_flight
        {
            if !impaired.load(Ordering::Acquire) && tail_lsn > persisted_tail_lsn {
                sb_pending_tail = Some(tail_lsn);
                continue;
            }
            for w in pending_sync_waiters.drain(..) {
                let res = if impaired.load(Ordering::Acquire) {
                    Err("journal engine impaired by fatal I/O error".to_string())
                } else {
                    Ok(())
                };
                let _ = w.send(res);
            }
            if let Some(ack) = shutdown_ack.take() {
                let _ = ack.send(());
            }
            info!(
                "en-journal-uring reactor exited cleanly (durable_lsn={durable_lsn}, persisted_tail_lsn={persisted_tail_lsn})"
            );
            return;
        }

        // Satisfy any FlushSync waiters if Step 3 cleared a redundant superblock
        // request and nothing remains in flight.
        if pending_records.is_empty()
            && in_flight.is_empty()
            && pad_in_flight.is_empty()
            && !sb_in_flight
            && sb_pending_tail.is_none()
            && !pending_sync_waiters.is_empty()
        {
            for w in pending_sync_waiters.drain(..) {
                let _ = w.send(Ok(()));
            }
        }

        // 5. Submit SQEs and wait for at least 1 CQE (or eventfd wakeup) when no more work is ready.
        let need_wait = (!submitted_any
            && (pending_records.is_empty()
                || blocked_on_capacity_or_pad
                || impaired.load(Ordering::Acquire)))
            || free_slots.is_empty();
        if need_wait {
            arm_eventfd(&mut ring, &mut eventfd_armed);
            // Full SeqCst fence paired with `ReactorWakeup::wake()` prevents store-load
            // reordering between publishing `sleeping = true` and checking `rx.is_empty()`.
            wakeup.sleeping.store(true, Ordering::SeqCst);
            if !rx.is_empty() {
                wakeup.sleeping.store(false, Ordering::SeqCst);
                if submitted_any {
                    let _ = ring.submit();
                }
            } else if let Err(e) = ring.submit_and_wait(1)
                && e.raw_os_error() != Some(libc::EINTR)
            {
                error!("io_uring submit_and_wait failed: {e}");
                impaired.store(true, Ordering::Release);
                sink.on_fatal_io_error(&format!("io_uring submit_and_wait failed: {e}"));
                return;
            }
            wakeup.sleeping.store(false, Ordering::SeqCst);
        } else if submitted_any
            && let Err(e) = ring.submit()
            && e.raw_os_error() != Some(libc::EINTR)
        {
            error!("io_uring submit failed: {e}");
            impaired.store(true, Ordering::Release);
            sink.on_fatal_io_error(&format!("io_uring submit failed: {e}"));
            return;
        }

        // 6. Reap all ready CQEs and advance contiguous `durable_lsn`.
        let mut cqe_batch: SmallVec<[(u64, i32); 64]> = SmallVec::new();
        {
            let mut cq = ring.completion();
            for cqe in &mut cq {
                cqe_batch.push((cqe.user_data(), cqe.result()));
            }
        }

        for (ud, res) in cqe_batch {
            if ud == EVENTFD_USER_DATA {
                eventfd_armed = false;
                wakeup.drain_eventfd();
                continue;
            }
            if ud == SUPERBLOCK_WRITE_UD {
                if res == BLOCK_SIZE as i32 {
                    if rwf_dsync_supported {
                        sb_in_flight = false;
                        persisted_tail_lsn = sb_inflight_tail;
                        tail_lsn_atomic.store(persisted_tail_lsn, Ordering::Release);
                        if sb_pending_tail.is_some_and(|t| t <= persisted_tail_lsn) {
                            sb_pending_tail = None;
                        }
                    } else {
                        // Wait for linked SUPERBLOCK_FSYNC_UD before advancing persisted_tail_lsn.
                        sb_write_ok = true;
                    }
                } else {
                    if rwf_dsync_supported {
                        sb_in_flight = false;
                    }
                    let msg = if res < 0 {
                        format!(
                            "journal superblock write failed: {}",
                            std::io::Error::from_raw_os_error(-res)
                        )
                    } else {
                        format!("journal superblock short write: {res}/{BLOCK_SIZE} bytes")
                    };
                    error!("{msg}");
                    impaired.store(true, Ordering::Release);
                    sink.on_fatal_io_error(&msg);
                }
                continue;
            }
            if ud == SUPERBLOCK_FSYNC_UD {
                sb_in_flight = false;
                if sb_write_ok && res >= 0 {
                    persisted_tail_lsn = sb_inflight_tail;
                    tail_lsn_atomic.store(persisted_tail_lsn, Ordering::Release);
                    if sb_pending_tail.is_some_and(|t| t <= persisted_tail_lsn) {
                        sb_pending_tail = None;
                    }
                } else if sb_write_ok && res < 0 {
                    let msg = format!(
                        "journal superblock linked fdatasync failed: {}",
                        std::io::Error::from_raw_os_error(-res)
                    );
                    error!("{msg}");
                    impaired.store(true, Ordering::Release);
                    sink.on_fatal_io_error(&msg);
                }
                sb_write_ok = false;
                continue;
            }

            let is_fsync_cqe = (ud & FSYNC_FLAG) != 0;
            let base_ud = ud & !FSYNC_FLAG;
            let is_pad = (base_ud & PAD_WRAP_FLAG) != 0;

            if !rwf_dsync_supported && !is_fsync_cqe {
                // Linked fallback mode: WriteFixed completed into page cache. Keep
                // the batch in-flight until the linked Fsync(DATASYNC) CQE returns.
                let batch_opt = if is_pad {
                    pad_in_flight.get_mut(&base_ud)
                } else {
                    in_flight.get_mut(&(base_ud as usize))
                };
                if let Some(batch) = batch_opt {
                    if res >= 0 && (res as usize) == batch.expected_len {
                        batch.write_ok = true;
                    } else {
                        let write_op_name = if fixed_buffers_registered {
                            "WriteFixed"
                        } else {
                            "Write"
                        };
                        let msg = if res < 0 {
                            format!(
                                "journal {write_op_name} failed: {}",
                                std::io::Error::from_raw_os_error(-res)
                            )
                        } else {
                            format!(
                                "journal short write: wrote {res} of {} bytes",
                                batch.expected_len
                            )
                        };
                        error!("{msg}");
                        impaired.store(true, Ordering::Release);
                        for w in batch.sync_waiters.drain(..) {
                            let _ = w.send(Err(msg.clone()));
                        }
                        sink.on_fatal_io_error(&msg);
                    }
                }
                continue;
            }

            // Terminal CQE for this batch: either single WriteFixed(RWF_DSYNC) or
            // the linked Fsync(DATASYNC) CQE when `!rwf_dsync_supported`.
            let finished = if is_pad {
                pad_in_flight.remove(&base_ud)
            } else {
                let slot_idx = base_ud as usize;
                let item = in_flight.remove(&slot_idx);
                if item.is_some() {
                    free_slots.push_back(slot_idx);
                }
                item
            };

            let Some(batch) = finished else {
                continue;
            };

            let ok = if is_fsync_cqe {
                batch.write_ok && res >= 0
            } else {
                res >= 0 && (res as usize) == batch.expected_len
            };
            if !ok {
                // If `!batch.write_ok` on an fsync CQE, the WriteFixed failure was
                // already reported and waiters failed; only report fresh fsync/write errors.
                if !is_fsync_cqe || batch.write_ok {
                    let write_op_name = if fixed_buffers_registered {
                        "WriteFixed"
                    } else {
                        "Write"
                    };
                    let msg = if is_fsync_cqe {
                        format!(
                            "journal linked fdatasync failed: {}",
                            std::io::Error::from_raw_os_error(-res)
                        )
                    } else if res < 0 {
                        format!(
                            "journal {write_op_name} failed: {}",
                            std::io::Error::from_raw_os_error(-res)
                        )
                    } else {
                        format!(
                            "journal short write: wrote {res} of {} bytes",
                            batch.expected_len
                        )
                    };
                    error!("{msg}");
                    impaired.store(true, Ordering::Release);
                    for w in batch.sync_waiters {
                        let _ = w.send(Err(msg.clone()));
                    }
                    sink.on_fatal_io_error(&msg);
                }
                continue;
            }

            if !batch.is_pad_wrap {
                let dur_us = batch.started_at.elapsed().as_micros() as u64;
                stats.record_sync_us(dur_us);
            }

            completed_ooo.insert(
                batch.batch_lsn,
                CompletedBatch {
                    end_lsn: batch.end_lsn,
                    notifications: batch.notifications,
                    sync_waiters: batch.sync_waiters,
                },
            );
        }

        // Advance contiguous `durable_lsn` prefix across completed out-of-order batches.
        while let Some(done) = completed_ooo.remove(&durable_lsn) {
            durable_lsn = done.end_lsn;
            if tracker.complete(durable_lsn, sink.as_ref()) {
                tail_lsn = tail_lsn.max(tracker.reclaimable_tail_lsn(durable_lsn));
                if tail_lsn > persisted_tail_lsn {
                    sb_pending_tail =
                        Some(sb_pending_tail.map_or(tail_lsn, |cur| cur.max(tail_lsn)));
                }
            }
            for n in done.notifications {
                sink.on_stream_durable(n.stream_id, n.epoch, n.extent_id, n.max_offset);
            }
            if sb_in_flight || sb_pending_tail.is_some() {
                pending_sync_waiters.extend(done.sync_waiters);
            } else {
                for w in done.sync_waiters {
                    let _ = w.send(Ok(()));
                }
            }
        }

        // If all in-flight work (including any pending superblock checkpoint) drained
        // and there are FlushSync waiters, satisfy them now.
        if pending_records.is_empty()
            && in_flight.is_empty()
            && pad_in_flight.is_empty()
            && !sb_in_flight
            && sb_pending_tail.is_none()
            && !pending_sync_waiters.is_empty()
        {
            for w in pending_sync_waiters.drain(..) {
                let _ = w.send(Ok(()));
            }
        }

        stats.inflight_io.store(
            (in_flight.len() + pad_in_flight.len()) as u64,
            Ordering::Relaxed,
        );
        stats.used_bytes.store(
            next_write_lsn.saturating_sub(persisted_tail_lsn),
            Ordering::Relaxed,
        );
    }
}

#[derive(Clone, Copy)]
struct WriteSqeDesc {
    ptr: *const u8,
    len: u32,
    buf_index: u16,
    phys_offset: u64,
    write_user_data: u64,
    fsync_user_data: u64,
}

#[derive(Clone, Copy)]
struct WriteSqeCaps {
    rwf_dsync_supported: bool,
    fixed_buffers_registered: bool,
    fixed_files_registered: bool,
}

fn push_write_sqe(
    ring: &mut IoUring,
    raw_fd: RawFd,
    desc: WriteSqeDesc,
    caps: WriteSqeCaps,
) -> Result<(), String> {
    let WriteSqeDesc {
        ptr,
        len,
        buf_index,
        phys_offset,
        write_user_data,
        fsync_user_data,
    } = desc;
    let WriteSqeCaps {
        rwf_dsync_supported,
        fixed_buffers_registered,
        fixed_files_registered,
    } = caps;
    let required_sqes = if rwf_dsync_supported { 1 } else { 2 };
    let sq_free = {
        let sq = ring.submission();
        sq.capacity() - sq.len()
    };
    if sq_free < required_sqes {
        ring.submit()
            .map_err(|e| format!("io_uring submit to free SQ slots failed: {e}"))?;
    }

    let rw_flags = if rwf_dsync_supported {
        libc::RWF_DSYNC
    } else {
        0
    };
    let mut sqe = match (fixed_buffers_registered, fixed_files_registered) {
        (true, true) => opcode::WriteFixed::new(types::Fixed(0), ptr, len, buf_index)
            .offset(phys_offset)
            .rw_flags(rw_flags)
            .build(),
        (true, false) => opcode::WriteFixed::new(types::Fd(raw_fd), ptr, len, buf_index)
            .offset(phys_offset)
            .rw_flags(rw_flags)
            .build(),
        (false, true) => opcode::Write::new(types::Fixed(0), ptr, len)
            .offset(phys_offset)
            .rw_flags(rw_flags)
            .build(),
        (false, false) => opcode::Write::new(types::Fd(raw_fd), ptr, len)
            .offset(phys_offset)
            .rw_flags(rw_flags)
            .build(),
    }
    .user_data(write_user_data);

    if rwf_dsync_supported {
        // SAFETY: `ptr` belongs to an aligned DMA buffer exclusively owned by this
        // in-flight slot until its CQE is reaped.
        unsafe {
            ring.submission()
                .push(&sqe)
                .map_err(|_| "io_uring SQ full pushing write(RWF_DSYNC)".to_string())?;
        }
    } else {
        sqe = sqe.flags(squeue::Flags::IO_LINK);
        let fsync_sqe = if fixed_files_registered {
            opcode::Fsync::new(types::Fixed(0))
                .flags(types::FsyncFlags::DATASYNC)
                .build()
                .user_data(fsync_user_data)
        } else {
            opcode::Fsync::new(types::Fd(raw_fd))
                .flags(types::FsyncFlags::DATASYNC)
                .build()
                .user_data(fsync_user_data)
        };
        // SAFETY: `ptr` belongs to an aligned DMA buffer exclusively owned until
        // both the Write and linked Fsync CQEs are reaped.
        unsafe {
            let mut sq = ring.submission();
            sq.push(&sqe)
                .map_err(|_| "io_uring SQ full pushing linked write".to_string())?;
            sq.push(&fsync_sqe)
                .map_err(|_| "io_uring SQ full pushing linked Fsync".to_string())?;
        }
    }
    Ok(())
}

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
use io_uring::{IoUring, opcode, squeue, types};
use log::{error, info, warn};
use quanta::Instant;
use smallvec::SmallVec;

use crate::aligned_buf::AlignedBuf;
use crate::error::JournalError;
use crate::format::{
    BATCH_HEADER_SIZE, BATCH_MAGIC, BLOCK_SIZE, BatchHeader, JournalRecord, PAD_WRAP_MAGIC,
    RING_DATA_OFFSET, Superblock, align_up_4k, crc32c_checksum,
};
use crate::tracker::ExtentPinTracker;
use crate::{CompletionSink, EngineCmd, JournalStats};

const EVENTFD_USER_DATA: u64 = u64::MAX;
const SUPERBLOCK_USER_DATA: u64 = u64::MAX - 1;
const PAD_WRAP_FLAG: u64 = 1u64 << 62;
const SUPERBLOCK_CHECKPOINT_DELTA_BYTES: u64 = 4 * 1024 * 1024; // 4 MiB
const RECLAIM_NORMAL_COOLDOWN: Duration = Duration::from_secs(2);
const RECLAIM_URGENT_COOLDOWN: Duration = Duration::from_millis(200);
const RECLAIM_MAX_PER_WAVE: usize = 32;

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
            return Err(JournalError::Io {
                op: "create eventfd",
                source: std::io::Error::last_os_error(),
            });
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

pub(crate) fn spawn_uring_reactor<C: CompletionSink>(
    params: UringInitParams<C>,
) -> Result<JoinHandle<()>, JournalError> {
    let rwf_dsync_supported = probe_rwf_dsync(&params.file, &params.superblock);
    if !rwf_dsync_supported {
        warn!(
            "RWF_DSYNC unsupported on journal backing filesystem; using io_uring WriteFixed + linked Fsync(DATASYNC)"
        );
    }

    // Verify IoUring creation synchronously so caller fails fast if io_uring is blocked by seccomp.
    let ring_entries = ((params.io_depth * 3) + 16).next_power_of_two().max(64) as u32;
    let ring = IoUring::new(ring_entries).map_err(|e| JournalError::Io {
        op: "create io_uring",
        source: e,
    })?;

    let handle = thread::Builder::new()
        .name("en-journal-uring".to_string())
        .spawn(move || {
            run_reactor(ring, params, rwf_dsync_supported);
        })
        .map_err(|e| JournalError::Io {
            op: "spawn en-journal-uring thread",
            source: e,
        })?;
    Ok(handle)
}

fn run_reactor<C: CompletionSink>(
    mut ring: IoUring,
    params: UringInitParams<C>,
    rwf_dsync_supported: bool,
) {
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
        .saturating_sub(max_batch_bytes as u64)
        .max(ring_bytes / 2);
    let high_watermark_bytes = (usable_ring_bytes as f64 * reclaim_high_watermark_ratio) as u64;
    let reclaim_free_target_bytes = (usable_ring_bytes as f64
        * (1.0 - reclaim_high_watermark_ratio + 0.15).clamp(0.15, 0.50))
        as u64;
    let mut durable_lsn = next_write_lsn;
    let mut persisted_tail_lsn = superblock.tail_lsn;
    let mut tail_lsn = superblock.tail_lsn;

    // Allocate `io_depth` data DMA buffers + 1 pad-wrap buffer + 1 superblock buffer.
    let pad_buf_idx = io_depth as u16;
    let sb_buf_idx = (io_depth + 1) as u16;
    let mut buffers: Vec<AlignedBuf> = Vec::with_capacity(io_depth + 2);
    for _ in 0..io_depth {
        buffers.push(AlignedBuf::new_zeroed(max_batch_bytes));
    }
    buffers.push(AlignedBuf::new_zeroed(BLOCK_SIZE)); // pad_buf_idx
    buffers.push(AlignedBuf::new_zeroed(BLOCK_SIZE)); // sb_buf_idx

    let iovecs: Vec<libc::iovec> = buffers.iter().map(AlignedBuf::as_iovec).collect();
    // SAFETY: `buffers` lives for the entire lifetime of `ring` in this thread and is
    // never reallocated or moved before `ring` drops at function exit.
    let reg_bufs = unsafe { ring.submitter().register_buffers(&iovecs) };
    if let Err(e) = reg_bufs {
        error!("io_uring register_buffers failed: {e}");
        impaired.store(true, Ordering::Release);
        sink.on_fatal_io_error(&format!("io_uring register_buffers failed: {e}"));
        return;
    }
    if let Err(e) = ring.submitter().register_files(&[file.as_raw_fd()]) {
        error!("io_uring register_files failed: {e}");
        impaired.store(true, Ordering::Release);
        sink.on_fatal_io_error(&format!("io_uring register_files failed: {e}"));
        return;
    }

    let mut free_slots: VecDeque<usize> = (0..io_depth).collect();
    let mut in_flight: BTreeMap<usize, InFlightBatch> = BTreeMap::new();
    let mut pad_in_flight: BTreeMap<u64, InFlightBatch> = BTreeMap::new();
    let mut completed_ooo: BTreeMap<u64, CompletedBatch> = BTreeMap::new();
    let mut pending_records: VecDeque<(JournalRecord, u64)> = VecDeque::new();
    let mut pending_sync_waiters: SmallVec<[crossbeam_channel::Sender<Result<(), String>>; 2]> =
        SmallVec::new();
    let mut sb_in_flight = false;
    let mut sb_pending_tail: Option<u64> = None;
    let mut eventfd_armed = false;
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
                    let new_tail = tracker.unpin_extent(stream_id, extent_id, durable_lsn);
                    if new_tail > tail_lsn {
                        tail_lsn = new_tail;
                        tail_lsn_atomic.store(tail_lsn, Ordering::Release);
                        if tail_lsn.saturating_sub(persisted_tail_lsn)
                            >= SUPERBLOCK_CHECKPOINT_DELTA_BYTES
                        {
                            sb_pending_tail = Some(tail_lsn);
                        }
                    }
                }
                EngineCmd::UnpinStream { stream_id } => {
                    let new_tail = tracker.unpin_stream(stream_id, durable_lsn);
                    if new_tail > tail_lsn {
                        tail_lsn = new_tail;
                        tail_lsn_atomic.store(tail_lsn, Ordering::Release);
                        if tail_lsn.saturating_sub(persisted_tail_lsn)
                            >= SUPERBLOCK_CHECKPOINT_DELTA_BYTES
                        {
                            sb_pending_tail = Some(tail_lsn);
                        }
                    }
                }
                EngineCmd::TriggerReclaim => {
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

        // 2. Pack pending records into free DMA slots (pipelined group-commit).
        let mut submitted_any = false;
        while !pending_records.is_empty()
            && !free_slots.is_empty()
            && !impaired.load(Ordering::Acquire)
        {
            let slot_idx = free_slots.pop_front().unwrap();
            // Check ring headroom BEFORE popping records from `pending_records` so
            // we never lose queued records while awaiting an `UnpinExtent` command.
            let ring_off = next_write_lsn % ring_bytes;
            let first_rec_aligned =
                align_up_4k(BATCH_HEADER_SIZE + pending_records.front().unwrap().0.encoded_len());
            let mut pad_bytes_est = 0u64;
            if ring_off + (first_rec_aligned as u64) > ring_bytes {
                pad_bytes_est = ring_bytes - ring_off;
            }
            let used_now = next_write_lsn.saturating_sub(tail_lsn);
            if pad_bytes_est > 0 && !pad_in_flight.is_empty() {
                // Wait for the previous PadWrap SQE to finish before reusing `pad_buf`.
                free_slots.push_front(slot_idx);
                break;
            }
            if used_now + pad_bytes_est + (first_rec_aligned as u64) > ring_bytes {
                free_slots.push_front(slot_idx);
                // Urgently notify oldest pinned extents so they seal & flush to S3.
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
                warn!(
                    "journal ring buffer full inside reactor (used={used_now}, cap={ring_bytes}); awaiting unpin"
                );
                break;
            }

            let max_room = ring_bytes.saturating_sub(used_now + pad_bytes_est) as usize;
            let batch_cap = max_batch_bytes.min(max_room);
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
            let mut batch_pins: SmallVec<[(StreamId, ExtentId); 8]> = SmallVec::new();

            let mut popped_reserved = 0u64;
            while let Some((front, _)) = pending_records.front() {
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
                let (sid, eid) = rec.stream_extent();
                batch_pins.push((sid, eid));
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
                let pad_ud = PAD_WRAP_FLAG | (pad_lsn & !PAD_WRAP_FLAG);
                push_write_sqe(
                    &mut ring,
                    pad_buf.as_ptr(),
                    BLOCK_SIZE as u32,
                    pad_buf_idx,
                    pad_phys,
                    pad_ud,
                    rwf_dsync_supported,
                );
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

            for (sid, eid) in batch_pins {
                tracker.pin(sid, eid, batch_lsn, end_lsn);
            }

            let phys_off = RING_DATA_OFFSET + (batch_lsn % ring_bytes);
            push_write_sqe(
                &mut ring,
                buf.as_ptr(),
                aligned_bytes as u32,
                slot_idx as u16,
                phys_off,
                slot_idx as u64,
                rwf_dsync_supported,
            );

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
                },
            );
            next_write_lsn = end_lsn;
            head_lsn_atomic.store(next_write_lsn, Ordering::Release);
            if popped_reserved > 0 {
                queued_bytes_atomic.fetch_sub(popped_reserved, Ordering::AcqRel);
            }
            let used_after = next_write_lsn.saturating_sub(tail_lsn);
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
            // ask ExtentNode to seal & flush the oldest pinned extents ahead of wrap.
            if used_after >= high_watermark_bytes {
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
            && let Some(new_tail) = sb_pending_tail.take()
            && new_tail > persisted_tail_lsn
        {
            superblock.superblock_seq = superblock.superblock_seq.saturating_add(1);
            superblock.tail_lsn = new_tail;
            let sb_buf = &mut buffers[sb_buf_idx as usize];
            superblock.encode_into(sb_buf);
            push_write_sqe(
                &mut ring,
                sb_buf.as_ptr(),
                BLOCK_SIZE as u32,
                sb_buf_idx,
                superblock.physical_offset(),
                SUPERBLOCK_USER_DATA,
                rwf_dsync_supported,
            );
            sb_in_flight = true;
            submitted_any = true;
        }

        // 4. Clean shutdown check once all pending + in-flight writes and final superblock finish.
        if shutting_down
            && pending_records.is_empty()
            && in_flight.is_empty()
            && pad_in_flight.is_empty()
            && !sb_in_flight
        {
            if tail_lsn > persisted_tail_lsn {
                sb_pending_tail = Some(tail_lsn);
                continue;
            }
            for w in pending_sync_waiters.drain(..) {
                let _ = w.send(Ok(()));
            }
            if let Some(ack) = shutdown_ack.take() {
                let _ = ack.send(());
            }
            info!(
                "en-journal-uring reactor exited cleanly (durable_lsn={durable_lsn}, tail_lsn={tail_lsn})"
            );
            return;
        }

        // 5. Submit SQEs and wait for at least 1 CQE (or eventfd wakeup) when no more work is ready.
        let need_wait = (!submitted_any && pending_records.is_empty()) || free_slots.is_empty();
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
            if ud == SUPERBLOCK_USER_DATA {
                sb_in_flight = false;
                if res == BLOCK_SIZE as i32 || (!rwf_dsync_supported && res == 0) {
                    persisted_tail_lsn = superblock.tail_lsn;
                } else if res < 0 {
                    let err = std::io::Error::from_raw_os_error(-res);
                    error!("journal superblock write failed: {err}");
                    impaired.store(true, Ordering::Release);
                    sink.on_fatal_io_error(&format!("journal superblock write failed: {err}"));
                }
                continue;
            }
            if ud == u64::MAX - 2 {
                // Linked Fsync CQE on fallback kernels without RWF_DSYNC.
                if res < 0 {
                    let err = std::io::Error::from_raw_os_error(-res);
                    error!("journal linked fdatasync failed: {err}");
                    impaired.store(true, Ordering::Release);
                    sink.on_fatal_io_error(&format!("journal linked fdatasync failed: {err}"));
                }
                continue;
            }

            let finished = if (ud & PAD_WRAP_FLAG) != 0 {
                pad_in_flight.remove(&ud)
            } else {
                let slot_idx = ud as usize;
                let item = in_flight.remove(&slot_idx);
                if item.is_some() {
                    free_slots.push_back(slot_idx);
                }
                item
            };

            let Some(batch) = finished else {
                continue;
            };

            if res < 0 || (res as usize) != batch.expected_len {
                let msg = if res < 0 {
                    format!(
                        "journal WriteFixed failed: {}",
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
            for n in done.notifications {
                sink.on_stream_durable(n.stream_id, n.epoch, n.extent_id, n.max_offset);
            }
            for w in done.sync_waiters {
                let _ = w.send(Ok(()));
            }
        }

        // If all in-flight work drained and there are standalone FlushSync waiters, satisfy them.
        if pending_records.is_empty()
            && in_flight.is_empty()
            && pad_in_flight.is_empty()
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
        stats
            .used_bytes
            .store(next_write_lsn.saturating_sub(tail_lsn), Ordering::Relaxed);
    }
}

#[allow(clippy::too_many_arguments)]
fn push_write_sqe(
    ring: &mut IoUring,
    ptr: *const u8,
    len: u32,
    buf_index: u16,
    phys_offset: u64,
    user_data: u64,
    rwf_dsync_supported: bool,
) {
    let mut sqe = opcode::WriteFixed::new(types::Fixed(0), ptr, len, buf_index)
        .offset(phys_offset)
        .build()
        .user_data(user_data);

    if rwf_dsync_supported {
        sqe = opcode::WriteFixed::new(types::Fixed(0), ptr, len, buf_index)
            .offset(phys_offset)
            .rw_flags(libc::RWF_DSYNC)
            .build()
            .user_data(user_data);
        // SAFETY: `ptr` belongs to fixed registered buffer `buf_index` which remains
        // exclusively owned by this in-flight slot until its CQE is reaped.
        unsafe {
            let _ = ring.submission().push(&sqe);
        }
    } else {
        sqe = sqe.flags(squeue::Flags::IO_LINK);
        let fsync_sqe = opcode::Fsync::new(types::Fixed(0))
            .flags(types::FsyncFlags::DATASYNC)
            .build()
            .user_data(u64::MAX - 2);
        // SAFETY: `ptr` belongs to fixed registered buffer `buf_index` owned until CQE.
        unsafe {
            let mut sq = ring.submission();
            let _ = sq.push(&sqe);
            let _ = sq.push(&fsync_sqe);
        }
    }
}

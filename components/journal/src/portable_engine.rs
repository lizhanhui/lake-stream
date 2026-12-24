//! Portable `pwrite` + `fdatasync` fallback reactor for `components/journal`.
//!
//! Used on non-Linux hosts and automatically on Linux hosts when `io_uring` is
//! blocked by container seccomp (`EPERM`/`ENOSYS`) or lacks required kernel opcodes.

use std::collections::VecDeque;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use common::types::{Epoch, ExtentId, StreamId};
use crossbeam_channel::Receiver;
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

const SUPERBLOCK_CHECKPOINT_DELTA_BYTES: u64 = 4 * 1024 * 1024;
const RECLAIM_NORMAL_COOLDOWN: Duration = Duration::from_secs(2);
const RECLAIM_URGENT_COOLDOWN: Duration = Duration::from_millis(200);
const RECLAIM_MAX_PER_WAVE: usize = 32;

pub(crate) struct PortableInitParams<C: CompletionSink> {
    pub(crate) file: File,
    pub(crate) superblock: Superblock,
    pub(crate) next_write_lsn: u64,
    pub(crate) max_batch_bytes: usize,
    pub(crate) reclaim_high_watermark_ratio: f64,
    pub(crate) tracker: ExtentPinTracker,
    pub(crate) rx: Receiver<EngineCmd>,
    pub(crate) sink: Arc<C>,
    pub(crate) stats: Arc<JournalStats>,
    pub(crate) impaired: Arc<AtomicBool>,
    pub(crate) tail_lsn_atomic: Arc<AtomicU64>,
    pub(crate) head_lsn_atomic: Arc<AtomicU64>,
    pub(crate) queued_bytes_atomic: Arc<AtomicU64>,
}

pub(crate) fn spawn_portable_reactor<C: CompletionSink>(
    params: PortableInitParams<C>,
) -> Result<JoinHandle<()>, JournalError> {
    thread::Builder::new()
        .name("en-journal-portable".to_string())
        .spawn(move || run_portable(params))
        .map_err(|e| {
            snafu::IntoError::into_error(
                crate::error::IoSnafu {
                    op: "spawn en-journal-portable thread",
                },
                e,
            )
        })
}

fn run_portable<C: CompletionSink>(params: PortableInitParams<C>) {
    let PortableInitParams {
        file,
        mut superblock,
        mut next_write_lsn,
        max_batch_bytes,
        reclaim_high_watermark_ratio,
        mut tracker,
        rx,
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
    let mut persisted_tail_lsn = superblock.tail_lsn;
    let mut tail_lsn = superblock.tail_lsn;
    let sb_checkpoint_delta =
        SUPERBLOCK_CHECKPOINT_DELTA_BYTES.min((ring_bytes / 4).max(BLOCK_SIZE as u64));
    let mut buf = AlignedBuf::new_zeroed(max_batch_bytes);
    let mut sb_buf = AlignedBuf::new_zeroed(BLOCK_SIZE);
    let mut pad_buf = AlignedBuf::new_zeroed(BLOCK_SIZE);
    let mut pending: VecDeque<(JournalRecord, u64)> = VecDeque::new();

    let persist_superblock = |file: &File,
                              superblock: &mut Superblock,
                              sb_buf: &mut AlignedBuf,
                              new_tail: u64,
                              persisted_tail_lsn: &mut u64,
                              tail_lsn_atomic: &AtomicU64|
     -> bool {
        if new_tail <= *persisted_tail_lsn {
            return true;
        }
        superblock.superblock_seq = superblock.superblock_seq.saturating_add(1);
        superblock.tail_lsn = new_tail;
        superblock.encode_into(sb_buf);
        if let Err(e) = file
            .write_all_at(sb_buf, superblock.physical_offset())
            .and_then(|()| file.sync_data())
        {
            warn!("portable journal superblock write failed: {e}");
            false
        } else {
            *persisted_tail_lsn = new_tail;
            tail_lsn_atomic.store(new_tail, Ordering::Release);
            true
        }
    };

    loop {
        let mut urgent = false;
        let first = match rx.recv() {
            Ok(c) => c,
            Err(_) => return,
        };
        let mut cmds = SmallVec::<[EngineCmd; 16]>::new();
        cmds.push(first);
        while let Ok(c) = rx.try_recv() {
            cmds.push(c);
        }

        let mut waiters = SmallVec::<[crossbeam_channel::Sender<Result<(), String>>; 2]>::new();
        let mut shutdown_ack = None;
        for cmd in cmds {
            match cmd {
                EngineCmd::Submit {
                    record,
                    reserved_bytes,
                } => pending.push_back((record, reserved_bytes)),
                EngineCmd::UnpinExtent {
                    stream_id,
                    extent_id,
                } => {
                    crate::retire_pending(
                        &mut pending,
                        &queued_bytes_atomic,
                        stream_id,
                        Some(extent_id),
                    );
                    tail_lsn =
                        tail_lsn.max(tracker.unpin_extent(stream_id, extent_id, next_write_lsn));
                }
                EngineCmd::UnpinStream { stream_id } => {
                    crate::retire_pending(&mut pending, &queued_bytes_atomic, stream_id, None);
                    tail_lsn = tail_lsn.max(tracker.unpin_stream(stream_id, next_write_lsn));
                }
                EngineCmd::TriggerReclaim => {
                    urgent = true;
                    if tail_lsn > persisted_tail_lsn {
                        let _ = persist_superblock(
                            &file,
                            &mut superblock,
                            &mut sb_buf,
                            tail_lsn,
                            &mut persisted_tail_lsn,
                            &tail_lsn_atomic,
                        );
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
                EngineCmd::FlushSync(reply) => waiters.push(reply),
                EngineCmd::Shutdown(reply) => shutdown_ack = Some(reply),
            }
        }

        // At most one wave per demand. No command processing between
        // choosing the markers and packing the copy in a dedicated block.
        let used = next_write_lsn.saturating_sub(persisted_tail_lsn);
        let mut cleaning = !impaired.load(Ordering::Acquire)
            && (urgent || (!pending.is_empty() && used >= high_watermark_bytes))
            && used + BLOCK_SIZE as u64 <= ring_bytes
            && tracker.prepare_copy(&mut pending, next_write_lsn, next_write_lsn);
        while !pending.is_empty() && !impaired.load(Ordering::Acquire) {
            let limit = ring_bytes - if cleaning { 0 } else { BLOCK_SIZE as u64 };
            let first_rec_aligned =
                align_up_4k(BATCH_HEADER_SIZE + pending.front().unwrap().0.encoded_len());
            let ring_off = next_write_lsn % ring_bytes;
            let pad_est = if ring_off + (first_rec_aligned as u64) > ring_bytes {
                ring_bytes - ring_off
            } else {
                0
            };
            if next_write_lsn.saturating_sub(persisted_tail_lsn)
                + pad_est
                + (first_rec_aligned as u64)
                > limit
            {
                if tail_lsn > persisted_tail_lsn {
                    let _ = persist_superblock(
                        &file,
                        &mut superblock,
                        &mut sb_buf,
                        tail_lsn,
                        &mut persisted_tail_lsn,
                        &tail_lsn_atomic,
                    );
                }
                if next_write_lsn.saturating_sub(persisted_tail_lsn)
                    + pad_est
                    + (first_rec_aligned as u64)
                    > limit
                {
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
                    break;
                }
            }

            let started = Instant::now();
            let mut off = BATCH_HEADER_SIZE;
            let mut rec_count = 0u32;
            let mut notifs: SmallVec<[(StreamId, Epoch, ExtentId, u64); 8]> = SmallVec::new();
            let mut marker_count = 0;
            let max_room = ring_bytes
                .saturating_sub(next_write_lsn.saturating_sub(persisted_tail_lsn) + pad_est)
                as usize;
            let contiguous = if pad_est == 0 {
                (ring_bytes - ring_off) as usize
            } else {
                max_batch_bytes
            };
            let batch_cap = if cleaning {
                BLOCK_SIZE
            } else {
                max_batch_bytes
                    .min(max_room.saturating_sub(BLOCK_SIZE))
                    .min(contiguous)
            };
            let batch_lsn = next_write_lsn + pad_est;

            let mut popped_reserved = 0u64;
            while let Some((front, reserved)) = pending.front() {
                if cleaning && *reserved != 0 {
                    break;
                }
                if matches!(front, JournalRecord::InitExtent { .. }) {
                    if marker_count == MARKERS_PER_BLOCK {
                        break;
                    }
                    marker_count += 1;
                }
                if off + front.encoded_len() > batch_cap {
                    if rec_count == 0
                        && let Some((_, rb)) = pending.pop_front()
                    {
                        queued_bytes_atomic.fetch_sub(rb, Ordering::AcqRel);
                    }
                    break;
                }
                let (rec, rb) = pending.pop_front().unwrap();
                popped_reserved = popped_reserved.saturating_add(rb);
                tracker.track_submission(&rec, batch_lsn, cleaning);
                if let JournalRecord::AppendEntries {
                    stream_id,
                    epoch,
                    extent_id,
                    max_offset,
                    ..
                } = &rec
                {
                    notifs.push((*stream_id, *epoch, *extent_id, *max_offset));
                }
                off += rec.encode_into(&mut buf[off..]);
                rec_count += 1;
            }
            if cleaning {
                stats
                    .relocated_markers_total
                    .fetch_add(rec_count as u64, Ordering::Relaxed);
                cleaning = false;
            }
            if rec_count == 0 {
                break;
            }

            let payload_bytes = off - BATCH_HEADER_SIZE;
            let aligned_bytes = align_up_4k(off);
            buf[off..aligned_bytes].fill(0);

            let ring_off = next_write_lsn % ring_bytes;
            if ring_off + (aligned_bytes as u64) > ring_bytes {
                let pad_bytes = ring_bytes - ring_off;
                let pad_hdr = BatchHeader {
                    magic: PAD_WRAP_MAGIC,
                    batch_lsn: next_write_lsn,
                    payload_bytes: 0,
                    aligned_bytes: pad_bytes as u32,
                    record_count: 0,
                    payload_crc32c: 0,
                };
                pad_buf.fill(0);
                pad_hdr.encode_into(&mut pad_buf);
                if let Err(e) = file.write_all_at(&pad_buf, RING_DATA_OFFSET + ring_off) {
                    impaired.store(true, Ordering::Release);
                    sink.on_fatal_io_error(&format!("journal pad failed: {e}"));
                    break;
                }
                next_write_lsn += pad_bytes;
            }

            let batch_lsn = next_write_lsn;
            let end_lsn = batch_lsn + aligned_bytes as u64;
            let hdr = BatchHeader {
                magic: BATCH_MAGIC,
                batch_lsn,
                payload_bytes: payload_bytes as u32,
                aligned_bytes: aligned_bytes as u32,
                record_count: rec_count,
                payload_crc32c: crc32c_checksum(&buf[BATCH_HEADER_SIZE..off]),
            };
            hdr.encode_into(&mut buf[..BATCH_HEADER_SIZE]);

            let phys = common::fault_point!(
                "journal.write",
                RING_DATA_OFFSET + (batch_lsn % ring_bytes),
                u64::MAX,
            );
            if let Err(e) = file
                .write_all_at(&buf[..aligned_bytes], phys)
                .and_then(|()| file.sync_data())
            {
                error!("portable journal write failed: {e}");
                impaired.store(true, Ordering::Release);
                sink.on_fatal_io_error(&format!("portable journal write failed: {e}"));
                break;
            }
            if tracker.complete(end_lsn, sink.as_ref()) {
                tail_lsn = tail_lsn.max(tracker.reclaimable_tail_lsn(end_lsn));
                let _ = persist_superblock(
                    &file,
                    &mut superblock,
                    &mut sb_buf,
                    tail_lsn,
                    &mut persisted_tail_lsn,
                    &tail_lsn_atomic,
                );
            }
            next_write_lsn = end_lsn;
            head_lsn_atomic.store(next_write_lsn, Ordering::Release);
            if popped_reserved > 0 {
                queued_bytes_atomic.fetch_sub(popped_reserved, Ordering::AcqRel);
            }
            stats.record_sync_us(started.elapsed().as_micros() as u64);
            stats.batches_total.fetch_add(1, Ordering::Relaxed);
            stats
                .writes_total
                .fetch_add(rec_count as u64, Ordering::Relaxed);
            stats
                .bytes_written_total
                .fetch_add(aligned_bytes as u64, Ordering::Relaxed);
            let used_after = next_write_lsn.saturating_sub(persisted_tail_lsn);
            stats.used_bytes.store(used_after, Ordering::Relaxed);
            if used_after >= high_watermark_bytes {
                if tail_lsn > persisted_tail_lsn {
                    let _ = persist_superblock(
                        &file,
                        &mut superblock,
                        &mut sb_buf,
                        tail_lsn,
                        &mut persisted_tail_lsn,
                        &tail_lsn_atomic,
                    );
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
            for (sid, ep, eid, max_off) in notifs {
                sink.on_stream_durable(sid, ep, eid, max_off);
            }
        }

        if !impaired.load(Ordering::Acquire)
            && (tail_lsn.saturating_sub(persisted_tail_lsn) >= sb_checkpoint_delta
                || (shutdown_ack.is_some() && tail_lsn > persisted_tail_lsn))
        {
            let _ = persist_superblock(
                &file,
                &mut superblock,
                &mut sb_buf,
                tail_lsn,
                &mut persisted_tail_lsn,
                &tail_lsn_atomic,
            );
        }

        let waiter_res = if !pending.is_empty() || impaired.load(Ordering::Acquire) {
            Err("portable journal engine impaired".to_string())
        } else {
            Ok(())
        };
        for w in waiters {
            let _ = w.send(waiter_res.clone());
        }
        if let Some(ack) = shutdown_ack {
            let _ = ack.send(());
            info!("en-journal-portable reactor exited cleanly");
            return;
        }
    }
}

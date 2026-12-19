//! Device/file initialization, ping-pong superblock resolution, and startup replay scanner.

use std::fs::{File, OpenOptions};
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::path::Path;

use log::{info, warn};
use snafu::ResultExt;

use crate::aligned_buf::AlignedBuf;
use crate::error::{IoSnafu, JournalError};
use crate::format::{
    BATCH_HEADER_SIZE, BATCH_MAGIC, BLOCK_SIZE, BatchHeader, JournalRecord, MIN_RING_DATA_BYTES,
    PAD_WRAP_MAGIC, RING_DATA_OFFSET, Superblock, align_down_4k_u64, crc32c_checksum,
    decode_batch_records,
};

/// One valid, CRC-verified batch recovered from disk on startup.
#[derive(Debug, Clone)]
pub struct ReplayedBatch {
    pub batch_lsn: u64,
    pub end_lsn: u64,
    pub records: Vec<JournalRecord>,
}

/// Result of scanning the journal ring buffer from `superblock.tail_lsn`.
#[derive(Debug)]
pub(crate) struct ReplayOutcome {
    pub(crate) superblock: Superblock,
    pub(crate) next_write_lsn: u64,
    pub(crate) batches: Vec<ReplayedBatch>,
    pub(crate) clean_boundary: bool,
}

/// Opened backing file/block-device ready for `io_uring` or portable I/O.
pub(crate) struct OpenedDevice {
    pub(crate) file: File,
    pub(crate) ring_data_bytes: u64,
    pub(crate) direct_io: bool,
}

#[cfg(target_os = "linux")]
fn query_block_device_size(file: &File) -> std::io::Result<Option<u64>> {
    use std::os::unix::fs::FileTypeExt;
    use std::os::unix::io::AsRawFd;

    let meta = file.metadata()?;
    if !meta.file_type().is_block_device() {
        return Ok(None);
    }
    // Linux BLKGETSIZE64 = _IOR(0x12, 114, size_t) = 0x80081272
    const BLKGETSIZE64: libc::c_ulong = 0x8008_1272;
    let mut size: u64 = 0;
    // SAFETY: `BLKGETSIZE64` writes a `u64` byte size into `size` for a valid block device fd.
    let rc = unsafe { libc::ioctl(file.as_raw_fd(), BLKGETSIZE64, &mut size as *mut u64) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(Some(size))
}

#[cfg(not(target_os = "linux"))]
fn query_block_device_size(_file: &File) -> std::io::Result<Option<u64>> {
    Ok(None)
}

fn open_with_flags(path: &Path, direct_io: bool) -> std::io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;

    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(target_os = "linux")]
    if direct_io {
        opts.custom_flags(libc::O_DIRECT);
    }
    let _ = direct_io;
    opts.open(path)
}

/// Open (or create + preallocate) a regular file or raw block device for the ring buffer.
pub(crate) fn open_device(
    path: &Path,
    configured_size_bytes: u64,
    prefer_direct_io: bool,
) -> Result<OpenedDevice, JournalError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).context(IoSnafu {
            op: "create journal parent dir",
        })?;
    }

    let (file, direct_io) = if prefer_direct_io {
        match open_with_flags(path, true) {
            Ok(f) => (f, true),
            Err(e)
                if e.kind() == ErrorKind::InvalidInput
                    || e.raw_os_error() == Some(libc::EINVAL) =>
            {
                warn!(
                    "O_DIRECT rejected for journal path {} ({e}); falling back to buffered I/O with RWF_DSYNC/fdatasync",
                    path.display()
                );
                (
                    open_with_flags(path, false).context(IoSnafu {
                        op: "open journal (buffered fallback)",
                    })?,
                    false,
                )
            }
            Err(e) => {
                return Err(JournalError::Io {
                    op: "open journal (O_DIRECT)",
                    source: e,
                });
            }
        }
    } else {
        (
            open_with_flags(path, false).context(IoSnafu { op: "open journal" })?,
            false,
        )
    };

    let min_total = RING_DATA_OFFSET + MIN_RING_DATA_BYTES;
    let total_bytes = if let Some(blk_size) = query_block_device_size(&file).context(IoSnafu {
        op: "query block device size",
    })? {
        if configured_size_bytes > 0 {
            blk_size.min(configured_size_bytes)
        } else {
            blk_size
        }
    } else {
        let existing_len = file
            .metadata()
            .context(IoSnafu {
                op: "stat journal file",
            })?
            .len();
        let target_len = if existing_len >= min_total {
            if configured_size_bytes > 0
                && align_down_4k_u64(configured_size_bytes) != align_down_4k_u64(existing_len)
            {
                return Err(JournalError::InvalidConfig {
                    message: format!(
                        "configured journal size ({} bytes) does not match existing journal file ({} bytes)",
                        align_down_4k_u64(configured_size_bytes),
                        align_down_4k_u64(existing_len)
                    ),
                });
            }
            existing_len
        } else if existing_len != 0 {
            // Never grow a truncated checkpoint into an apparently clean, empty ring.
            return Err(JournalError::DeviceTooSmall {
                actual_bytes: existing_len,
                min_bytes: min_total,
            });
        } else if configured_size_bytes >= min_total {
            align_down_4k_u64(configured_size_bytes)
        } else {
            return Err(JournalError::DeviceTooSmall {
                actual_bytes: configured_size_bytes.max(existing_len),
                min_bytes: min_total,
            });
        };
        if existing_len < target_len {
            preallocate_file(&file, target_len)?;
        }
        target_len
    };

    let aligned_total = align_down_4k_u64(total_bytes);
    if aligned_total < min_total {
        return Err(JournalError::DeviceTooSmall {
            actual_bytes: aligned_total,
            min_bytes: min_total,
        });
    }
    let ring_data_bytes = aligned_total - RING_DATA_OFFSET;

    Ok(OpenedDevice {
        file,
        ring_data_bytes,
        direct_io,
    })
}

fn preallocate_file(file: &File, target_len: u64) -> Result<(), JournalError> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: `fallocate` preallocates disk blocks without copying zeros on ext4/xfs.
        let rc = unsafe { libc::fallocate(file.as_raw_fd(), 0, 0, target_len as libc::off_t) };
        if rc == 0 {
            file.sync_all().context(IoSnafu {
                op: "sync preallocated journal file",
            })?;
            return Ok(());
        }
    }
    file.set_len(target_len).context(IoSnafu {
        op: "set_len journal file",
    })?;
    file.sync_all().context(IoSnafu {
        op: "sync journal file",
    })?;
    Ok(())
}

/// Read ping-pong superblocks (blocks 0 and 1), or initialize block 0 on a fresh journal.
pub(crate) fn load_or_init_superblock(
    file: &File,
    ring_data_bytes: u64,
) -> Result<Superblock, JournalError> {
    let mut sb_buf = AlignedBuf::new_zeroed(BLOCK_SIZE * 2);
    file.read_exact_at(&mut sb_buf, 0).context(IoSnafu {
        op: "read journal superblocks",
    })?;

    let sb_a = Superblock::decode(&sb_buf[0..BLOCK_SIZE]);
    let sb_b = Superblock::decode(&sb_buf[BLOCK_SIZE..BLOCK_SIZE * 2]);

    let latest = match (sb_a, sb_b) {
        (Some(a), Some(b)) => Some(if b.superblock_seq > a.superblock_seq {
            b
        } else {
            a
        }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    };

    if let Some(sb) = latest {
        if sb.ring_data_bytes != ring_data_bytes {
            return Err(JournalError::InvalidConfig {
                message: format!(
                    "journal superblock ring_data_bytes ({}) does not match device/config ({ring_data_bytes}); \
                     refusing to open with mismatched ring geometry",
                    sb.ring_data_bytes
                ),
            });
        }
        return Ok(sb);
    }

    // Fresh/unformatted journal: write initial superblock at slot 0 (seq = 0).
    let fresh = Superblock {
        ring_data_bytes,
        superblock_seq: 0,
        tail_lsn: 0,
        owner_incarnation: 0,
    };
    let mut blk = AlignedBuf::new_zeroed(BLOCK_SIZE);
    fresh.encode_into(&mut blk);
    file.write_all_at(&blk, fresh.physical_offset())
        .context(IoSnafu {
            op: "write initial superblock",
        })?;
    file.sync_data().context(IoSnafu {
        op: "sync initial superblock",
    })?;
    info!("initialized fresh journal ring buffer (ring_data_bytes={ring_data_bytes}, tail_lsn=0)");
    Ok(fresh)
}

/// Publish the new owner in the alternate slot before accepting writes.
pub(crate) fn checkpoint_owner(
    file: &File,
    sb: &mut Superblock,
    owner: u64,
) -> Result<(), JournalError> {
    sb.superblock_seq =
        sb.superblock_seq
            .checked_add(1)
            .ok_or_else(|| JournalError::InvalidConfig {
                message: "journal checkpoint sequence exhausted".into(),
            })?;
    sb.owner_incarnation = owner;
    let mut block = AlignedBuf::new_zeroed(BLOCK_SIZE);
    sb.encode_into(&mut block);
    file.write_all_at(&block, sb.physical_offset())
        .and_then(|()| file.sync_data())
        .context(IoSnafu {
            op: "persist journal owner",
        })
}

/// Scan forward from `superblock.tail_lsn` in 4 KiB steps, validating monotonic
/// `batch_lsn` and `CRC32C` checksums until reaching the first unwritten or torn slot.
pub(crate) fn scan_from_tail(
    file: &File,
    superblock: Superblock,
    max_batch_bytes: usize,
) -> Result<ReplayOutcome, JournalError> {
    let ring_bytes = superblock.ring_data_bytes;
    let mut scan_lsn = superblock.tail_lsn;
    let mut clean_boundary = false;
    let mut batches = Vec::new();

    let buf_cap = max_batch_bytes.max(BLOCK_SIZE * 4);
    let mut read_buf = AlignedBuf::new_zeroed(buf_cap);

    while scan_lsn.saturating_sub(superblock.tail_lsn) < ring_bytes {
        let ring_off = scan_lsn % ring_bytes;
        let phys_off = RING_DATA_OFFSET + ring_off;

        // Read the leading 4 KiB block containing the BatchHeader.
        file.read_exact_at(&mut read_buf[..BLOCK_SIZE], phys_off)
            .context(IoSnafu {
                op: "read journal batch header",
            })?;

        let Some(hdr) = BatchHeader::decode(&read_buf[..BATCH_HEADER_SIZE]) else {
            clean_boundary = read_buf[..BLOCK_SIZE].iter().all(|&b| b == 0);
            break;
        };
        if hdr.batch_lsn != scan_lsn {
            // Only a valid previous lap (not a future LSN) is a clean end.
            clean_boundary = hdr.batch_lsn < scan_lsn && hdr.batch_lsn % ring_bytes == ring_off;
            break;
        }

        let aligned = hdr.aligned_bytes as usize;
        if hdr.magic == PAD_WRAP_MAGIC {
            // Verify PadWrap stops exactly at the physical ring boundary.
            if ring_off + (aligned as u64) != ring_bytes {
                break;
            }
            scan_lsn = scan_lsn.saturating_add(aligned as u64);
            continue;
        }

        if hdr.magic != BATCH_MAGIC {
            break;
        }
        let payload_len = hdr.payload_bytes as usize;
        if BATCH_HEADER_SIZE + payload_len > aligned || ring_off + (aligned as u64) > ring_bytes {
            break;
        }
        if aligned > crate::format::MAX_JOURNAL_BATCH_BYTES {
            // A header with valid magic, CRC32C, and matching monotonic `batch_lsn`
            // exceeds our hard replay batch ceiling — fail startup explicitly rather
            // than treating it as a torn write and silently discarding later batches.
            return Err(JournalError::InvalidConfig {
                message: format!(
                    "journal batch at LSN {scan_lsn} has aligned_bytes={aligned} exceeding format ceiling ({})",
                    crate::format::MAX_JOURNAL_BATCH_BYTES
                ),
            });
        }
        if aligned > read_buf.len() {
            // An earlier run wrote a batch larger than the current `max_batch_bytes`
            // config: grow the aligned replay buffer so recovery never silently truncates.
            let mut grown = AlignedBuf::new_zeroed(aligned);
            grown[..BLOCK_SIZE].copy_from_slice(&read_buf[..BLOCK_SIZE]);
            read_buf = grown;
        }

        if aligned > BLOCK_SIZE {
            file.read_exact_at(
                &mut read_buf[BLOCK_SIZE..aligned],
                phys_off + BLOCK_SIZE as u64,
            )
            .context(IoSnafu {
                op: "read journal batch body",
            })?;
        }

        let payload = &read_buf[BATCH_HEADER_SIZE..BATCH_HEADER_SIZE + payload_len];
        if crc32c_checksum(payload) != hdr.payload_crc32c {
            // Torn multi-sector write at crash boundary: stop replay cleanly here.
            break;
        }

        let Some(records) = decode_batch_records(payload, hdr.record_count) else {
            break;
        };

        let end_lsn = scan_lsn + aligned as u64;
        batches.push(ReplayedBatch {
            batch_lsn: scan_lsn,
            end_lsn,
            records,
        });
        scan_lsn = end_lsn;
    }

    info!(
        "journal replay complete: tail_lsn={}, next_write_lsn={}, recovered_batches={}",
        superblock.tail_lsn,
        scan_lsn,
        batches.len()
    );

    Ok(ReplayOutcome {
        superblock,
        next_write_lsn: scan_lsn,
        clean_boundary,
        batches,
    })
}

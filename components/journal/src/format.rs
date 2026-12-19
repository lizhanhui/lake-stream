//! Crash-safe, 4 KiB-aligned on-disk ring-buffer format for `StorageClass::JournalS3`.
//!
//! Physical layout of the block device or preallocated journal file:
//! - `[0 .. 4096)`: Superblock slot A (even `superblock_seq`)
//! - `[4096 .. 8192)`: Superblock slot B (odd `superblock_seq`)
//! - `[8192 .. 8192 + ring_data_bytes)`: Circular 4 KiB-aligned `JournalBatch` frames
//!
//! Every batch carries its monotonic logical byte LSN (`batch_lsn`) inside its
//! CRC32C-protected header plus a full `payload_crc32c` over all encoded records.
//! On startup replay, any stale previous-lap sector fails `header.batch_lsn == scan_lsn`
//! and any multi-sector torn write fails `payload_crc32c`, stopping recovery cleanly
//! at the exact durable prefix.

use bytes::Bytes;
use common::types::{EntrySequence, Epoch, ExtentId, ExtentPolicy, StreamId, TimestampType};

pub const BLOCK_SIZE: usize = 4096;
pub const RING_DATA_OFFSET: u64 = (BLOCK_SIZE * 2) as u64; // 8 KiB
pub const MIN_RING_DATA_BYTES: u64 = 1024 * 1024; // 1 MiB minimum ring data region
/// Hard format ceiling for a single 4 KiB-aligned `JournalBatch` enforced
/// identically by admission (`JournalConfig::max_batch_bytes`) and startup replay.
pub const MAX_JOURNAL_BATCH_BYTES: usize = 64 * 1024 * 1024; // 64 MiB

pub const SUPERBLOCK_MAGIC: [u8; 8] = *b"LSJRNL01";
pub const SUPERBLOCK_VERSION: u32 = 1;
const SUPERBLOCK_USED_BYTES: usize = 48;

pub const BATCH_MAGIC: u32 = 0x4C53_4A42; // "LSJB"
pub const PAD_WRAP_MAGIC: u32 = 0x4C53_5057; // "LSPW"
pub const BATCH_HEADER_SIZE: usize = 32;

const REC_INIT_EXTENT: u8 = 1;
const REC_APPEND_ENTRIES: u8 = 2;
const REC_SEAL_EXTENT: u8 = 3;

#[inline]
pub const fn align_up_4k(n: usize) -> usize {
    (n + (BLOCK_SIZE - 1)) & !(BLOCK_SIZE - 1)
}

#[inline]
pub const fn align_down_4k_u64(n: u64) -> u64 {
    n & !((BLOCK_SIZE as u64) - 1)
}

/// Hardware-accelerated SIMD CRC32C (Castagnoli / iSCSI) checksum via `crc-fast`.
#[inline]
pub(crate) fn crc32c_checksum(data: &[u8]) -> u32 {
    crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, data) as u32
}

/// Ping-pong 4 KiB superblock persisted at physical offset `0` (slot 0) or `4096` (slot 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Superblock {
    pub ring_data_bytes: u64,
    pub superblock_seq: u64,
    pub tail_lsn: u64,
    /// Last process to open this ring. Zero for legacy or unverified checkpoints.
    pub owner_incarnation: u64,
}

impl Superblock {
    /// Physical offset for this superblock's ping-pong slot (`0` or `4096`).
    #[inline]
    pub const fn physical_offset(&self) -> u64 {
        (self.superblock_seq & 1) * (BLOCK_SIZE as u64)
    }

    pub fn encode_into(&self, dst: &mut [u8]) {
        assert!(dst.len() >= BLOCK_SIZE);
        dst[..BLOCK_SIZE].fill(0);
        dst[0..8].copy_from_slice(&SUPERBLOCK_MAGIC);
        dst[8..12].copy_from_slice(&SUPERBLOCK_VERSION.to_le_bytes());
        dst[12..16].copy_from_slice(&(BLOCK_SIZE as u32).to_le_bytes());
        dst[16..24].copy_from_slice(&RING_DATA_OFFSET.to_le_bytes());
        dst[24..32].copy_from_slice(&self.ring_data_bytes.to_le_bytes());
        dst[32..40].copy_from_slice(&self.superblock_seq.to_le_bytes());
        dst[40..48].copy_from_slice(&self.tail_lsn.to_le_bytes());
        let crc = crc32c_checksum(&dst[0..SUPERBLOCK_USED_BYTES]);
        dst[48..52].copy_from_slice(&crc.to_le_bytes());
        // Keep the v1 CRC and geometry intact. Bind the optional extension
        // to this checkpoint, including its sequence and tail.
        dst[52..60].copy_from_slice(&self.owner_incarnation.to_le_bytes());
        let owner_crc = Self::owner_checksum(dst);
        dst[60..64].copy_from_slice(&owner_crc.to_le_bytes());
    }

    fn owner_checksum(block: &[u8]) -> u32 {
        // Exclude the base CRC: a valid message followed by its own CRC
        // has a constant residue and would not bind the owner to the slot.
        let mut data = [0u8; SUPERBLOCK_USED_BYTES + 8];
        data[..SUPERBLOCK_USED_BYTES].copy_from_slice(&block[..SUPERBLOCK_USED_BYTES]);
        data[SUPERBLOCK_USED_BYTES..].copy_from_slice(&block[52..60]);
        crc32c_checksum(&data)
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < 52 {
            return None;
        }
        if src[0..8] != SUPERBLOCK_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(src[8..12].try_into().ok()?);
        let block_size = u32::from_le_bytes(src[12..16].try_into().ok()?);
        let ring_offset = u64::from_le_bytes(src[16..24].try_into().ok()?);
        if version != SUPERBLOCK_VERSION
            || block_size as usize != BLOCK_SIZE
            || ring_offset != RING_DATA_OFFSET
        {
            return None;
        }
        let stored_crc = u32::from_le_bytes(src[48..52].try_into().ok()?);
        if crc32c_checksum(&src[0..SUPERBLOCK_USED_BYTES]) != stored_crc {
            return None;
        }
        let ring_data_bytes = u64::from_le_bytes(src[24..32].try_into().ok()?);
        let superblock_seq = u64::from_le_bytes(src[32..40].try_into().ok()?);
        let tail_lsn = u64::from_le_bytes(src[40..48].try_into().ok()?);
        if ring_data_bytes < MIN_RING_DATA_BYTES
            || !ring_data_bytes.is_multiple_of(BLOCK_SIZE as u64)
            || !tail_lsn.is_multiple_of(BLOCK_SIZE as u64)
        {
            return None;
        }
        Some(Self {
            ring_data_bytes,
            superblock_seq,
            tail_lsn,
            owner_incarnation: if src.len() >= 64
                && Self::owner_checksum(src).to_le_bytes() == src[60..64]
            {
                u64::from_le_bytes(src[52..60].try_into().ok()?)
            } else {
                // Old checkpoint or damaged extension: replay data, but do
                // not use absence of records as evidence for an empty seal.
                0
            },
        })
    }
}

/// 32-byte header at the start of every 4 KiB-aligned batch (or `PadWrap` marker).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchHeader {
    pub magic: u32,
    pub batch_lsn: u64,
    pub payload_bytes: u32,
    pub aligned_bytes: u32,
    pub record_count: u32,
    pub payload_crc32c: u32,
}

impl BatchHeader {
    pub fn encode_into(&self, dst: &mut [u8]) {
        assert!(dst.len() >= BATCH_HEADER_SIZE);
        dst[0..4].copy_from_slice(&self.magic.to_le_bytes());
        dst[4..12].copy_from_slice(&self.batch_lsn.to_le_bytes());
        dst[12..16].copy_from_slice(&self.payload_bytes.to_le_bytes());
        dst[16..20].copy_from_slice(&self.aligned_bytes.to_le_bytes());
        dst[20..24].copy_from_slice(&self.record_count.to_le_bytes());
        dst[24..28].copy_from_slice(&self.payload_crc32c.to_le_bytes());
        let hcrc = crc32c_checksum(&dst[0..28]);
        dst[28..32].copy_from_slice(&hcrc.to_le_bytes());
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < BATCH_HEADER_SIZE {
            return None;
        }
        let stored_hcrc = u32::from_le_bytes(src[28..32].try_into().ok()?);
        if crc32c_checksum(&src[0..28]) != stored_hcrc {
            return None;
        }
        let magic = u32::from_le_bytes(src[0..4].try_into().ok()?);
        if magic != BATCH_MAGIC && magic != PAD_WRAP_MAGIC {
            return None;
        }
        let batch_lsn = u64::from_le_bytes(src[4..12].try_into().ok()?);
        let payload_bytes = u32::from_le_bytes(src[12..16].try_into().ok()?);
        let aligned_bytes = u32::from_le_bytes(src[16..20].try_into().ok()?);
        let record_count = u32::from_le_bytes(src[20..24].try_into().ok()?);
        let payload_crc32c = u32::from_le_bytes(src[24..28].try_into().ok()?);
        if aligned_bytes == 0 || !(aligned_bytes as usize).is_multiple_of(BLOCK_SIZE) {
            return None;
        }
        Some(Self {
            magic,
            batch_lsn,
            payload_bytes,
            aligned_bytes,
            record_count,
            payload_crc32c,
        })
    }
}

/// Logical Primary-only journal record persisted inside a `JournalBatch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalRecord {
    InitExtent {
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        extent_capacity: u32,
        replication_factor: u8,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    },
    AppendEntries {
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        /// Highest inclusive logical offset covered by these entries (`start_offset + offset_span - 1`).
        max_offset: u64,
        start_byte_pos: u64,
        entry_count: u32,
        offset_span: u32,
        sequences: Vec<EntrySequence>,
        /// Zero-copy slice of already-stamped 16-byte-header arena entries from `ExtentWriter`.
        raw_entries: Bytes,
    },
    SealExtent {
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        producer_state: Option<Bytes>,
    },
}

impl JournalRecord {
    /// Fixed serialized byte length of [`JournalRecord::InitExtent`].
    pub const INIT_EXTENT_ENCODED_LEN: usize = 39;

    /// Exact serialized byte length of [`JournalRecord::AppendEntries`] given
    /// `raw_entries_len` and `sequence_count`.
    #[inline]
    pub const fn append_entries_encoded_len(
        raw_entries_len: usize,
        sequence_count: usize,
    ) -> usize {
        53 + sequence_count * 14 + raw_entries_len
    }

    pub fn stream_extent(&self) -> (StreamId, ExtentId) {
        match self {
            Self::InitExtent {
                stream_id,
                extent_id,
                ..
            }
            | Self::AppendEntries {
                stream_id,
                extent_id,
                ..
            }
            | Self::SealExtent {
                stream_id,
                extent_id,
                ..
            } => (*stream_id, *extent_id),
        }
    }

    /// Exact serialized byte length of this record inside a batch payload.
    pub fn encoded_len(&self) -> usize {
        match self {
            Self::InitExtent { .. } => {
                // tag(1) + sid(4) + epoch(4) + eid(4) + start_off(8) + cap(4)
                // + rf(1) + ts_type(1) + cache(2) + min_cap(4) + max_cap(4) + scale(1) + pool(1)
                39
            }
            Self::AppendEntries {
                sequences,
                raw_entries,
                ..
            } => {
                // tag(1) + sid(4) + epoch(4) + eid(4) + start_off(8) + max_off(8)
                // + byte_pos(8) + entry_count(4) + offset_span(4) + seq_cnt(4)
                // + seqs(cnt * 14) + raw_len(4) + raw_entries
                53 + sequences.len() * 14 + raw_entries.len()
            }
            Self::SealExtent { producer_state, .. } => {
                // tag(1) + sid(4) + epoch(4) + eid(4) + start_off(8) + end_off(8)
                // + first_ts(8) + max_ts(8) + ps_len(4) + ps_bytes
                49 + producer_state.as_ref().map_or(0, Bytes::len)
            }
        }
    }

    /// Append this record's binary encoding into `dst[offset..]` and return bytes written.
    pub fn encode_into(&self, dst: &mut [u8]) -> usize {
        let mut p = 0usize;
        let put_u8 = |v: u8, buf: &mut [u8], pos: &mut usize| {
            buf[*pos] = v;
            *pos += 1;
        };
        let put_u16 = |v: u16, buf: &mut [u8], pos: &mut usize| {
            buf[*pos..*pos + 2].copy_from_slice(&v.to_le_bytes());
            *pos += 2;
        };
        let put_u32 = |v: u32, buf: &mut [u8], pos: &mut usize| {
            buf[*pos..*pos + 4].copy_from_slice(&v.to_le_bytes());
            *pos += 4;
        };
        let put_u64 = |v: u64, buf: &mut [u8], pos: &mut usize| {
            buf[*pos..*pos + 8].copy_from_slice(&v.to_le_bytes());
            *pos += 8;
        };

        match self {
            Self::InitExtent {
                stream_id,
                epoch,
                extent_id,
                start_offset,
                extent_capacity,
                replication_factor,
                timestamp_type,
                policy,
            } => {
                put_u8(REC_INIT_EXTENT, dst, &mut p);
                put_u32(stream_id.0, dst, &mut p);
                put_u32(epoch.0, dst, &mut p);
                put_u32(extent_id.0, dst, &mut p);
                put_u64(*start_offset, dst, &mut p);
                put_u32(*extent_capacity, dst, &mut p);
                put_u8(*replication_factor, dst, &mut p);
                put_u8(timestamp_type.as_u8(), dst, &mut p);
                put_u16(policy.cache, dst, &mut p);
                put_u32(policy.min_capacity, dst, &mut p);
                put_u32(policy.max_capacity, dst, &mut p);
                put_u8(policy.scale_factor, dst, &mut p);
                put_u8(u8::from(policy.enable_extent_pool), dst, &mut p);
            }
            Self::AppendEntries {
                stream_id,
                epoch,
                extent_id,
                start_offset,
                max_offset,
                start_byte_pos,
                entry_count,
                offset_span,
                sequences,
                raw_entries,
            } => {
                put_u8(REC_APPEND_ENTRIES, dst, &mut p);
                put_u32(stream_id.0, dst, &mut p);
                put_u32(epoch.0, dst, &mut p);
                put_u32(extent_id.0, dst, &mut p);
                put_u64(*start_offset, dst, &mut p);
                put_u64(*max_offset, dst, &mut p);
                put_u64(*start_byte_pos, dst, &mut p);
                put_u32(*entry_count, dst, &mut p);
                put_u32(*offset_span, dst, &mut p);
                put_u32(sequences.len() as u32, dst, &mut p);
                for seq in sequences {
                    dst[p..p + 8].copy_from_slice(&seq.producer_id.to_le_bytes());
                    p += 8;
                    dst[p..p + 2].copy_from_slice(&seq.producer_epoch.to_le_bytes());
                    p += 2;
                    dst[p..p + 4].copy_from_slice(&seq.base_sequence.to_le_bytes());
                    p += 4;
                }
                put_u32(raw_entries.len() as u32, dst, &mut p);
                dst[p..p + raw_entries.len()].copy_from_slice(raw_entries);
                p += raw_entries.len();
            }
            Self::SealExtent {
                stream_id,
                epoch,
                extent_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                producer_state,
            } => {
                put_u8(REC_SEAL_EXTENT, dst, &mut p);
                put_u32(stream_id.0, dst, &mut p);
                put_u32(epoch.0, dst, &mut p);
                put_u32(extent_id.0, dst, &mut p);
                put_u64(*start_offset, dst, &mut p);
                put_u64(*end_offset, dst, &mut p);
                put_u64(*first_timestamp_ms, dst, &mut p);
                put_u64(*max_timestamp_ms, dst, &mut p);
                let ps = producer_state.as_deref().unwrap_or(&[]);
                put_u32(ps.len() as u32, dst, &mut p);
                dst[p..p + ps.len()].copy_from_slice(ps);
                p += ps.len();
            }
        }
        p
    }
}

/// Decode `record_count` records from a validated batch payload slice.
pub fn decode_batch_records(payload: &[u8], record_count: u32) -> Option<Vec<JournalRecord>> {
    let mut records = Vec::with_capacity(record_count as usize);
    let mut p = 0usize;

    let read_u8 = |buf: &[u8], pos: &mut usize| -> Option<u8> {
        let v = *buf.get(*pos)?;
        *pos += 1;
        Some(v)
    };
    let read_u16 = |buf: &[u8], pos: &mut usize| -> Option<u16> {
        let slice = buf.get(*pos..*pos + 2)?;
        *pos += 2;
        Some(u16::from_le_bytes(slice.try_into().ok()?))
    };
    let read_u32 = |buf: &[u8], pos: &mut usize| -> Option<u32> {
        let slice = buf.get(*pos..*pos + 4)?;
        *pos += 4;
        Some(u32::from_le_bytes(slice.try_into().ok()?))
    };
    let read_u64 = |buf: &[u8], pos: &mut usize| -> Option<u64> {
        let slice = buf.get(*pos..*pos + 8)?;
        *pos += 8;
        Some(u64::from_le_bytes(slice.try_into().ok()?))
    };

    for _ in 0..record_count {
        let tag = read_u8(payload, &mut p)?;
        match tag {
            REC_INIT_EXTENT => {
                let stream_id = StreamId(read_u32(payload, &mut p)?);
                let epoch = Epoch(read_u32(payload, &mut p)?);
                let extent_id = ExtentId(read_u32(payload, &mut p)?);
                let start_offset = read_u64(payload, &mut p)?;
                let extent_capacity = read_u32(payload, &mut p)?;
                let replication_factor = read_u8(payload, &mut p)?;
                let timestamp_type = TimestampType::from_u8(read_u8(payload, &mut p)?)?;
                let cache = read_u16(payload, &mut p)?;
                let min_capacity = read_u32(payload, &mut p)?;
                let max_capacity = read_u32(payload, &mut p)?;
                let scale_factor = read_u8(payload, &mut p)?;
                let enable_extent_pool = read_u8(payload, &mut p)? != 0;
                records.push(JournalRecord::InitExtent {
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                    extent_capacity,
                    replication_factor,
                    timestamp_type,
                    policy: ExtentPolicy {
                        cache,
                        min_capacity,
                        max_capacity,
                        scale_factor,
                        enable_extent_pool,
                    },
                });
            }
            REC_APPEND_ENTRIES => {
                let stream_id = StreamId(read_u32(payload, &mut p)?);
                let epoch = Epoch(read_u32(payload, &mut p)?);
                let extent_id = ExtentId(read_u32(payload, &mut p)?);
                let start_offset = read_u64(payload, &mut p)?;
                let max_offset = read_u64(payload, &mut p)?;
                let start_byte_pos = read_u64(payload, &mut p)?;
                let entry_count = read_u32(payload, &mut p)?;
                let offset_span = read_u32(payload, &mut p)?;
                let seq_cnt = read_u32(payload, &mut p)? as usize;
                if seq_cnt.checked_mul(14)? > payload.len().saturating_sub(p) {
                    return None;
                }
                let mut sequences = Vec::with_capacity(seq_cnt);
                for _ in 0..seq_cnt {
                    let pid = i64::from_le_bytes(payload.get(p..p + 8)?.try_into().ok()?);
                    p += 8;
                    let pep = i16::from_le_bytes(payload.get(p..p + 2)?.try_into().ok()?);
                    p += 2;
                    let bseq = i32::from_le_bytes(payload.get(p..p + 4)?.try_into().ok()?);
                    p += 4;
                    sequences.push(EntrySequence {
                        producer_id: pid,
                        producer_epoch: pep,
                        base_sequence: bseq,
                    });
                }
                let raw_len = read_u32(payload, &mut p)? as usize;
                let raw_slice = payload.get(p..p + raw_len)?;
                p += raw_len;
                records.push(JournalRecord::AppendEntries {
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                    max_offset,
                    start_byte_pos,
                    entry_count,
                    offset_span,
                    sequences,
                    raw_entries: Bytes::copy_from_slice(raw_slice),
                });
            }
            REC_SEAL_EXTENT => {
                let stream_id = StreamId(read_u32(payload, &mut p)?);
                let epoch = Epoch(read_u32(payload, &mut p)?);
                let extent_id = ExtentId(read_u32(payload, &mut p)?);
                let start_offset = read_u64(payload, &mut p)?;
                let end_offset = read_u64(payload, &mut p)?;
                let first_timestamp_ms = read_u64(payload, &mut p)?;
                let max_timestamp_ms = read_u64(payload, &mut p)?;
                let ps_len = read_u32(payload, &mut p)? as usize;
                let ps_slice = payload.get(p..p + ps_len)?;
                p += ps_len;
                let producer_state =
                    (!ps_slice.is_empty()).then(|| Bytes::copy_from_slice(ps_slice));
                records.push(JournalRecord::SealExtent {
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    producer_state,
                });
            }
            _ => return None,
        }
    }

    (p == payload.len()).then_some(records)
}

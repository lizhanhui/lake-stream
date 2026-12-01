//! S3 extent file codec: encode sealed extents for S3 upload and decode headers
//! for S3 range-read and timestamp lookup.
//!
//! ## File Layout (v3, chunk-compressed with per-record & per-chunk timestamps)
//!
//! ```text
//! ┌─ Header (fixed 80 bytes) ──────────────────────────────┐
//! │  magic, version(3), flags, stream_id, start_offset,     │
//! │  end_offset, record_count, index_interval,              │
//! │  chunk_count, data_size, crc32, compression, pad,       │
//! │  min_timestamp_ms, max_timestamp_ms, reserved           │
//! ├─ Chunk Offset Index ────────────────────────────────────┤
//! │  [chunk_count × u32 BE]                                 │
//! │  entry[i] = byte offset of chunk[i] within data section │
//! ├─ Chunk Max-Timestamp Index ─────────────────────────────┤
//! │  [chunk_count × u64 BE]                                 │
//! │  ts[i] = max timestamp_ms of records in chunk[i]        │
//! ├─ Data (compressed chunks) ──────────────────────────────┤
//! │  chunk[0]: [crc32:u32 BE] + compress(records[0..64])    │
//! │  ...                                                    │
//! │  Uncompressed: [len:u32 BE][ts:u64 BE][payload]...      │
//! └─────────────────────────────────────────────────────────┘
//! ```

use bytes::Bytes;
use common::types::StreamId;

use crate::extent::{Extent, RECORD_HEADER_SIZE};

/// Magic bytes identifying an S3 extent file: "SEXT" in ASCII.
pub const S3_EXTENT_MAGIC: u32 = 0x53455854;

/// Current S3 extent file format version (v3: 80B header + chunk max-timestamp index + 12B record headers).
pub const S3_EXTENT_VERSION: u16 = 3;

/// Fixed header size in bytes.
pub const S3_EXTENT_HEADER_SIZE: usize = 80;

/// Default sparse index / chunk interval: one entry per N records.
pub const S3_INDEX_INTERVAL: u32 = 64;

/// A single decompressed record cached by `S3ReadCache`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedRecord {
    pub timestamp_ms: u64,
    pub payload: Bytes,
}

// ── Compression ─────────────────────────────────────────────────────────────

/// Compression algorithm for S3 extent chunks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Compression {
    None = 0,
    Zstd = 1,
    Lz4 = 2,
}

impl Compression {
    /// Parse from a u8 tag.
    pub fn from_u8(v: u8) -> Result<Self, CodecError> {
        match v {
            0 => Ok(Self::None),
            1 => Ok(Self::Zstd),
            2 => Ok(Self::Lz4),
            _ => Err(UnsupportedCompressionSnafu { tag: v }.build()),
        }
    }

    /// Parse from a config string ("none", "zstd", "lz4").
    pub fn from_config(s: &str) -> Result<Self, CodecError> {
        match s.to_ascii_lowercase().as_str() {
            "none" | "" => Ok(Self::None),
            "zstd" => Ok(Self::Zstd),
            "lz4" => Ok(Self::Lz4),
            _ => Err(UnknownCompressionNameSnafu {
                name: s.to_string(),
            }
            .build()),
        }
    }

    fn compress(&self, data: &[u8]) -> Vec<u8> {
        match self {
            Compression::None => data.to_vec(),
            Compression::Zstd => zstd::bulk::compress(data, 3).expect("zstd compress"),
            Compression::Lz4 => lz4::block::compress(data, None, false).expect("lz4 compress"),
        }
    }

    pub fn decompress(
        &self,
        data: &[u8],
        max_decompressed_size: usize,
    ) -> Result<Vec<u8>, CodecError> {
        match self {
            Compression::None => Ok(data.to_vec()),
            Compression::Zstd => zstd::bulk::decompress(data, max_decompressed_size).map_err(|e| {
                DecompressFailedSnafu {
                    message: format!("zstd: {e}"),
                }
                .build()
            }),
            Compression::Lz4 => lz4::block::decompress(data, Some(max_decompressed_size as i32))
                .map_err(|e| {
                    DecompressFailedSnafu {
                        message: format!("lz4: {e}"),
                    }
                    .build()
                }),
        }
    }
}

// ── Header ──────────────────────────────────────────────────────────────────

/// Parsed S3 extent file header (80 bytes).
///
/// Layout (all big-endian):
/// ```text
/// offset  field              type
///  0      magic              u32
///  4      version            u16   (3)
///  6      flags              u16
///  8      stream_id          u64
/// 16      start_offset       u64
/// 24      end_offset         u64
/// 32      record_count       u32
/// 36      index_interval     u32
/// 40      chunk_count        u32
/// 44      data_size          u32   (total compressed data bytes)
/// 48      crc32              u32   (over offset index + ts index + data)
/// 52      compression        u8    (0=none, 1=zstd, 2=lz4)
/// 53      _pad               [u8; 3]
/// 56      min_timestamp_ms   u64
/// 64      max_timestamp_ms   u64
/// 72      _reserved          [u8; 8]
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ExtentHeader {
    pub magic: u32,
    pub version: u16,
    pub flags: u16,
    pub stream_id: u64,
    pub start_offset: u64,
    pub end_offset: u64,
    pub record_count: u32,
    pub index_interval: u32,
    /// Number of chunks (each chunk holds up to `index_interval` records).
    /// Equal to `ceil(record_count / index_interval)`.
    pub chunk_count: u32,
    /// Total size of the data section (sum of all compressed chunk bytes).
    pub data_size: u32,
    /// CRC32 over chunk offset index + chunk max-timestamp index + data section.
    pub crc32: u32,
    /// Compression algorithm used for each chunk.
    pub compression: Compression,
    /// Minimum record timestamp (Unix ms) in this extent (0 when empty).
    pub min_timestamp_ms: u64,
    /// Maximum record timestamp (Unix ms) in this extent (0 when empty).
    pub max_timestamp_ms: u64,
}

impl S3ExtentHeader {
    /// Encode this header into a fixed 80-byte array.
    pub fn encode(&self) -> [u8; S3_EXTENT_HEADER_SIZE] {
        let mut buf = [0u8; S3_EXTENT_HEADER_SIZE];
        buf[0..4].copy_from_slice(&self.magic.to_be_bytes());
        buf[4..6].copy_from_slice(&self.version.to_be_bytes());
        buf[6..8].copy_from_slice(&self.flags.to_be_bytes());
        buf[8..16].copy_from_slice(&self.stream_id.to_be_bytes());
        buf[16..24].copy_from_slice(&self.start_offset.to_be_bytes());
        buf[24..32].copy_from_slice(&self.end_offset.to_be_bytes());
        buf[32..36].copy_from_slice(&self.record_count.to_be_bytes());
        buf[36..40].copy_from_slice(&self.index_interval.to_be_bytes());
        buf[40..44].copy_from_slice(&self.chunk_count.to_be_bytes());
        buf[44..48].copy_from_slice(&self.data_size.to_be_bytes());
        buf[48..52].copy_from_slice(&self.crc32.to_be_bytes());
        buf[52] = self.compression as u8;
        // bytes 53..56 are zero padding
        buf[56..64].copy_from_slice(&self.min_timestamp_ms.to_be_bytes());
        buf[64..72].copy_from_slice(&self.max_timestamp_ms.to_be_bytes());
        // bytes 72..80 are reserved (already zeroed)
        buf
    }

    /// Decode a header from a byte slice (must be at least 80 bytes).
    pub fn decode(buf: &[u8]) -> Result<Self, CodecError> {
        if buf.len() < S3_EXTENT_HEADER_SIZE {
            return Err(HeaderTooShortSnafu { size: buf.len() }.build());
        }
        let magic = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
        if magic != S3_EXTENT_MAGIC {
            return Err(BadMagicSnafu { magic }.build());
        }
        let version = u16::from_be_bytes([buf[4], buf[5]]);
        if version != S3_EXTENT_VERSION {
            return Err(UnsupportedVersionSnafu { version }.build());
        }
        let flags = u16::from_be_bytes([buf[6], buf[7]]);
        let stream_id = u64::from_be_bytes(buf[8..16].try_into().unwrap());
        let start_offset = u64::from_be_bytes(buf[16..24].try_into().unwrap());
        let end_offset = u64::from_be_bytes(buf[24..32].try_into().unwrap());
        let record_count = u32::from_be_bytes(buf[32..36].try_into().unwrap());
        let index_interval = u32::from_be_bytes(buf[36..40].try_into().unwrap());
        let chunk_count = u32::from_be_bytes(buf[40..44].try_into().unwrap());
        let data_size = u32::from_be_bytes(buf[44..48].try_into().unwrap());
        let crc32 = u32::from_be_bytes(buf[48..52].try_into().unwrap());
        let compression = Compression::from_u8(buf[52])?;
        let min_timestamp_ms = u64::from_be_bytes(buf[56..64].try_into().unwrap());
        let max_timestamp_ms = u64::from_be_bytes(buf[64..72].try_into().unwrap());

        Ok(Self {
            magic,
            version,
            flags,
            stream_id,
            start_offset,
            end_offset,
            record_count,
            index_interval,
            chunk_count,
            data_size,
            crc32,
            compression,
            min_timestamp_ms,
            max_timestamp_ms,
        })
    }

    /// Whether each chunk in this S3 object carries a leading 4-byte CRC32 prefix.
    #[inline]
    pub fn has_chunk_crc32(&self) -> bool {
        self.flags & S3_FLAG_CHUNK_CRC32 != 0
    }

    /// Byte offset where the chunk offset index starts (immediately after header).
    pub fn index_offset(&self) -> usize {
        S3_EXTENT_HEADER_SIZE
    }

    /// Byte offset where the chunk max-timestamp index starts (after chunk offset index).
    pub fn timestamp_index_offset(&self) -> usize {
        S3_EXTENT_HEADER_SIZE + self.chunk_count as usize * 4
    }

    /// Byte offset where the data section starts (after header + offset index + timestamp index).
    pub fn data_offset(&self) -> usize {
        S3_EXTENT_HEADER_SIZE + self.chunk_count as usize * 12
    }
}

// ── Key ─────────────────────────────────────────────────────────────────────

/// Build the S3 object key for an extent.
///
/// Format: `{namespace}/data/{stream_id}/{start_offset}_{end_offset}.dat`
pub fn s3_key(namespace: &str, stream_id: StreamId, start_offset: u64, end_offset: u64) -> String {
    format!(
        "{}/data/{}/{}_{}.dat",
        namespace, stream_id.0, start_offset, end_offset,
    )
}

// ── Encode ──────────────────────────────────────────────────────────────────

/// Lightweight zero-copy snapshot of a sealed extent's range and chunk boundaries.
///
/// Captured in microseconds under `stream.inner.read()` so the lock can be
/// released immediately and the heavy encoding + CRC32 work can run on a
/// background blocking thread (`tokio::task::spawn_blocking`) without blocking
/// Tokio async workers or stream rollovers.
pub struct ExtentFlushSnapshot {
    pub stream_id: StreamId,
    pub start_offset: u64,
    pub actual_end_offset: u64,
    pub record_count: u32,
    pub index_interval: u32,
    pub min_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub data: Bytes,
    pub chunk_starts: Vec<u32>,
    pub chunk_max_timestamps: Vec<u64>,
}

impl ExtentFlushSnapshot {
    /// Capture a zero-copy snapshot of `[extent.start_offset, min(end_offset, local_end))`.
    pub fn from_extent(stream_id: StreamId, extent: &Extent, end_offset: u64) -> Self {
        let start_offset = extent.start_offset.0;
        let local_count = extent.message_count() as u32;
        let requested_count = if end_offset > start_offset {
            (end_offset - start_offset) as u32
        } else {
            0
        };
        let record_count = std::cmp::min(requested_count, local_count);
        if record_count < requested_count {
            log::warn!(
                "encode_extent_range: local count ({local_count}) < requested ({requested_count}) \
                 for stream {stream_id} at [{start_offset}, {end_offset}), \
                 encoding {record_count} records under partial key",
            );
        }
        let actual_end_offset = start_offset + record_count as u64;
        let (min_timestamp_ms, max_timestamp_ms) = if record_count == 0 {
            (0, 0)
        } else {
            let min_ts = extent.record_timestamp_at_seq(0).unwrap_or(0);
            let max_ts = extent
                .record_timestamp_at_seq((record_count - 1) as u64)
                .unwrap_or(min_ts);
            (min_ts, max_ts)
        };

        let data: Bytes = if record_count == 0 {
            Bytes::new()
        } else {
            let full_data = extent.committed_data();
            if record_count < local_count {
                let local_end_seq = record_count as u64;
                let byte_end = extent
                    .index_lookup(local_end_seq)
                    .map(|bp| bp as usize)
                    .unwrap_or(full_data.len())
                    .min(full_data.len());
                full_data.slice(0..byte_end)
            } else {
                full_data
            }
        };

        // Choose `index_interval` (starting at 64, halving down to 1) so no
        // multi-record chunk exceeds `TARGET_MAX_CHUNK_RAW_BYTES` (ISSUE-005).
        let mut index_interval = S3_INDEX_INTERVAL;
        let chunk_starts = if record_count == 0 {
            Vec::new()
        } else {
            loop {
                let chunk_count = record_count.div_ceil(index_interval);
                let mut starts = Vec::with_capacity(chunk_count as usize);
                let mut max_chunk_bytes = 0usize;
                for i in 0..chunk_count {
                    let chunk_start_seq = (i * index_interval) as u64;
                    let byte_start = if chunk_start_seq == 0 {
                        0u32
                    } else {
                        extent.index_lookup(chunk_start_seq).unwrap_or(0) as u32
                    };
                    if let Some(&prev_start) = starts.last() {
                        max_chunk_bytes = max_chunk_bytes
                            .max((byte_start as usize).saturating_sub(prev_start as usize));
                    }
                    starts.push(byte_start);
                }
                if let Some(&last_start) = starts.last() {
                    max_chunk_bytes =
                        max_chunk_bytes.max(data.len().saturating_sub(last_start as usize));
                }
                if max_chunk_bytes <= TARGET_MAX_CHUNK_RAW_BYTES || index_interval == 1 {
                    break starts;
                }
                index_interval = (index_interval / 2).max(1);
            }
        };

        let mut chunk_max_timestamps = Vec::with_capacity(chunk_starts.len());
        for i in 0..chunk_starts.len() as u32 {
            let chunk_end_exclusive = ((i + 1) * index_interval).min(record_count);
            let last_seq = chunk_end_exclusive.saturating_sub(1) as u64;
            chunk_max_timestamps.push(extent.record_timestamp_at_seq(last_seq).unwrap_or(0));
        }

        Self {
            stream_id,
            start_offset,
            actual_end_offset,
            record_count,
            index_interval,
            min_timestamp_ms,
            max_timestamp_ms,
            data,
            chunk_starts,
            chunk_max_timestamps,
        }
    }

    /// Encode this snapshot into the S3 v3 `.dat` file format
    /// (`header + chunk_offsets + chunk_max_timestamps + data`)
    /// using a single pre-sized allocation.
    ///
    /// Every chunk is prefixed with a 4-byte big-endian CRC32 over its stored
    /// bytes (`S3_FLAG_CHUNK_CRC32`) so range reads validate per-chunk integrity.
    pub fn encode(self, compression: Compression) -> Vec<u8> {
        let chunk_count = self.chunk_starts.len() as u32;
        let offset_index_size = self.chunk_starts.len() * 4;
        let ts_index_size = self.chunk_max_timestamps.len() * 8;
        let header_and_indices_len = S3_EXTENT_HEADER_SIZE + offset_index_size + ts_index_size;
        let per_chunk_crc_overhead = self.chunk_starts.len() * 4;

        let mut out =
            Vec::with_capacity(header_and_indices_len + self.data.len() + per_chunk_crc_overhead);
        // Reserve space for header + offset index + max-timestamp index up front.
        out.resize(header_and_indices_len, 0);

        let ts_index_base = S3_EXTENT_HEADER_SIZE + offset_index_size;
        for (i, &max_ts) in self.chunk_max_timestamps.iter().enumerate() {
            let ts_pos = ts_index_base + i * 8;
            out[ts_pos..ts_pos + 8].copy_from_slice(&max_ts.to_be_bytes());
        }

        let data_len = self.data.len();
        for i in 0..self.chunk_starts.len() {
            let byte_start = self.chunk_starts[i] as usize;
            let byte_end = if i + 1 < self.chunk_starts.len() {
                self.chunk_starts[i + 1] as usize
            } else {
                data_len
            };
            let stored_offset = (out.len() - header_and_indices_len) as u32;
            let idx_pos = S3_EXTENT_HEADER_SIZE + i * 4;
            out[idx_pos..idx_pos + 4].copy_from_slice(&stored_offset.to_be_bytes());

            let raw_chunk = &self.data[byte_start..byte_end];
            match compression {
                Compression::None => {
                    let chunk_crc = crc32fast::hash(raw_chunk);
                    out.extend_from_slice(&chunk_crc.to_be_bytes());
                    out.extend_from_slice(raw_chunk);
                }
                Compression::Zstd | Compression::Lz4 => {
                    let compressed_chunk = compression.compress(raw_chunk);
                    let chunk_crc = crc32fast::hash(&compressed_chunk);
                    out.extend_from_slice(&chunk_crc.to_be_bytes());
                    out.extend_from_slice(&compressed_chunk);
                }
            }
        }

        let data_size = (out.len() - header_and_indices_len) as u32;

        // Whole-object CRC32 over offset index + timestamp index + chunk data.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&out[S3_EXTENT_HEADER_SIZE..]);
        let crc32 = hasher.finalize();

        let header = S3ExtentHeader {
            magic: S3_EXTENT_MAGIC,
            version: S3_EXTENT_VERSION,
            flags: S3_FLAG_CHUNK_CRC32,
            stream_id: self.stream_id.0 as u64,
            start_offset: self.start_offset,
            end_offset: self.actual_end_offset,
            record_count: self.record_count,
            index_interval: self.index_interval,
            chunk_count,
            data_size,
            crc32,
            compression,
            min_timestamp_ms: self.min_timestamp_ms,
            max_timestamp_ms: self.max_timestamp_ms,
        };
        out[..S3_EXTENT_HEADER_SIZE].copy_from_slice(&header.encode());
        out
    }
}

/// Encode a sealed extent into the S3 file format with chunk-based compression.
///
/// Records are grouped into chunks of `S3_INDEX_INTERVAL` (64) records each.
/// Each chunk is compressed independently with the given `compression` algorithm.
/// The chunk index stores the byte offset of each compressed chunk within the
/// data section.
///
/// The extent must be sealed. Returns the complete file bytes
/// (header + chunk index + compressed data).
pub fn encode_extent(stream_id: StreamId, extent: &Extent, compression: Compression) -> Vec<u8> {
    let end_offset = extent.start_offset.0 + extent.message_count();
    ExtentFlushSnapshot::from_extent(stream_id, extent, end_offset).encode(compression)
}

/// Encode a sealed extent for S3 upload, respecting an authoritative end_offset.
///
/// During DR flush, a secondary may hold more or fewer records than the
/// quorum-committed point:
/// - **More data**: encodes only `[start_offset, end_offset)`, trimming excess.
/// - **Less data**: encodes all local data `[start_offset, local_end)` under a
///   different S3 key so it doesn't overwrite the canonical object. The canonical
///   key is reserved for replicas with full data.
///
/// Returns `(encoded_bytes, actual_end_offset)`. The caller must use
/// `actual_end_offset` (not the requested `end_offset`) to build the S3 key.
/// When `actual_end_offset == end_offset`, the upload uses the canonical key.
pub fn encode_extent_range(
    stream_id: StreamId,
    extent: &Extent,
    compression: Compression,
    end_offset: u64,
) -> (Vec<u8>, u64) {
    let snapshot = ExtentFlushSnapshot::from_extent(stream_id, extent, end_offset);
    let actual_end_offset = snapshot.actual_end_offset;
    (snapshot.encode(compression), actual_end_offset)
}

// ── Decode / Cold-Read Helpers ──────────────────────────────────────────────

/// Header flag indicating every stored chunk is prefixed with a 4-byte
/// big-endian CRC32 checksum over its stored chunk bytes (`[crc32: u32 BE][payload]`).
/// Enables per-chunk integrity verification on partial byte-range cold reads (ISSUE-011).
pub const S3_FLAG_CHUNK_CRC32: u16 = 0x0001;

/// Target raw byte ceiling per multi-record chunk (32 MiB).
///
/// When large records would cause a 64-record chunk to exceed this ceiling
/// (e.g. 64 × 1 MiB + 256 B > 64 MiB), `ExtentFlushSnapshot` dynamically halves
/// `index_interval` (`64 → 32 → 16 → 8 → 4 → 2 → 1`) so every chunk stays
/// bounded and readable after eviction (ISSUE-005).
pub const TARGET_MAX_CHUNK_RAW_BYTES: usize = 32 * 1024 * 1024;

/// Maximum decompressed size accepted for a single chunk (256 MiB, matching
/// `DEFAULT_MAX_EXTENT_CAPACITY` so any single record that fits in an extent
/// is guaranteed readable after flush & eviction).
pub const DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES: usize = 256 * 1024 * 1024;

/// Decode the chunk offset index from the bytes starting at `header.index_offset()`.
///
/// `index_bytes` must contain at least `header.chunk_count * 4` bytes.
pub fn decode_chunk_index(
    header: &S3ExtentHeader,
    index_bytes: &[u8],
) -> Result<Vec<u32>, CodecError> {
    let needed = header.chunk_count as usize * 4;
    if index_bytes.len() < needed {
        return Err(CorruptDataSnafu {
            message: format!(
                "chunk index truncated: got {} bytes, need {needed}",
                index_bytes.len()
            ),
        }
        .build());
    }
    let mut offsets = Vec::with_capacity(header.chunk_count as usize);
    for i in 0..header.chunk_count as usize {
        let pos = i * 4;
        let off = u32::from_be_bytes([
            index_bytes[pos],
            index_bytes[pos + 1],
            index_bytes[pos + 2],
            index_bytes[pos + 3],
        ]);
        if off > header.data_size {
            return Err(CorruptDataSnafu {
                message: format!(
                    "chunk {i} offset {off} exceeds data_size {}",
                    header.data_size
                ),
            }
            .build());
        }
        if let Some(&prev) = offsets.last()
            && off < prev
        {
            return Err(CorruptDataSnafu {
                message: format!("chunk index not monotonic at chunk {i}: {off} < {prev}"),
            }
            .build());
        }
        offsets.push(off);
    }
    Ok(offsets)
}

/// Decode the chunk max-timestamp index from the bytes starting at
/// `header.timestamp_index_offset()`.
///
/// `ts_bytes` must contain at least `header.chunk_count * 8` bytes.
pub fn decode_chunk_max_timestamps(
    header: &S3ExtentHeader,
    ts_bytes: &[u8],
) -> Result<Vec<u64>, CodecError> {
    let needed = header.chunk_count as usize * 8;
    if ts_bytes.len() < needed {
        return Err(CorruptDataSnafu {
            message: format!(
                "chunk timestamp index truncated: got {} bytes, need {needed}",
                ts_bytes.len()
            ),
        }
        .build());
    }
    let mut timestamps = Vec::with_capacity(header.chunk_count as usize);
    for i in 0..header.chunk_count as usize {
        let pos = i * 8;
        let ts = u64::from_be_bytes(ts_bytes[pos..pos + 8].try_into().unwrap());
        if let Some(&prev) = timestamps.last()
            && ts < prev
        {
            return Err(CorruptDataSnafu {
                message: format!(
                    "chunk max-timestamp index not monotonic at chunk {i}: {ts} < {prev}"
                ),
            }
            .build());
        }
        timestamps.push(ts);
    }
    Ok(timestamps)
}

/// Compute the byte range `(start, end_exclusive)` within the full S3 object
/// for chunk `chunk_idx`.
pub fn chunk_byte_range(
    header: &S3ExtentHeader,
    chunk_offsets: &[u32],
    chunk_idx: u32,
) -> Result<(usize, usize), CodecError> {
    let idx = chunk_idx as usize;
    if idx >= chunk_offsets.len() {
        return Err(CorruptDataSnafu {
            message: format!(
                "chunk index {chunk_idx} out of bounds (chunk_count={})",
                chunk_offsets.len()
            ),
        }
        .build());
    }
    let data_base = header.data_offset();
    let rel_start = chunk_offsets[idx] as usize;
    let rel_end = if idx + 1 < chunk_offsets.len() {
        chunk_offsets[idx + 1] as usize
    } else {
        header.data_size as usize
    };
    if rel_end < rel_start {
        return Err(CorruptDataSnafu {
            message: format!("invalid chunk {chunk_idx} range: {rel_start}..{rel_end}"),
        }
        .build());
    }
    Ok((data_base + rel_start, data_base + rel_end))
}

/// Decompress a single chunk (validating its 4-byte CRC32 prefix when
/// `has_chunk_crc32` is true) and parse its `[len:u32 BE][timestamp_ms:u64 BE][payload]` records.
pub fn decode_chunk_records(
    compression: Compression,
    stored_chunk: &[u8],
    max_decompressed_size: usize,
    has_chunk_crc32: bool,
) -> Result<Vec<CachedRecord>, CodecError> {
    let compressed_chunk = if has_chunk_crc32 {
        if stored_chunk.len() < 4 {
            return Err(CorruptDataSnafu {
                message: format!(
                    "chunk truncated before 4-byte CRC32 prefix: {} bytes",
                    stored_chunk.len()
                ),
            }
            .build());
        }
        let expected_crc = u32::from_be_bytes(stored_chunk[0..4].try_into().unwrap());
        let body = &stored_chunk[4..];
        let actual_crc = crc32fast::hash(body);
        if actual_crc != expected_crc {
            return Err(CorruptDataSnafu {
                message: format!(
                    "chunk CRC32 mismatch: expected={expected_crc:#010x}, actual={actual_crc:#010x}"
                ),
            }
            .build());
        }
        body
    } else {
        stored_chunk
    };

    let raw = compression.decompress(compressed_chunk, max_decompressed_size)?;
    let mut records = Vec::new();
    let mut pos = 0usize;
    while pos < raw.len() {
        if pos + RECORD_HEADER_SIZE > raw.len() {
            return Err(CorruptDataSnafu {
                message: format!("truncated record header at byte {pos} of {}", raw.len()),
            }
            .build());
        }
        let len = u32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
        let timestamp_ms =
            u64::from_be_bytes(raw[pos + 4..pos + RECORD_HEADER_SIZE].try_into().unwrap());
        pos += RECORD_HEADER_SIZE;
        if pos + len > raw.len() {
            return Err(CorruptDataSnafu {
                message: format!(
                    "truncated record payload at byte {pos}: need {len}, have {}",
                    raw.len() - pos
                ),
            }
            .build());
        }
        records.push(CachedRecord {
            timestamp_ms,
            payload: Bytes::copy_from_slice(&raw[pos..pos + len]),
        });
        pos += len;
    }
    Ok(records)
}

// ── Errors ──────────────────────────────────────────────────────────────────

/// Errors from S3 extent codec operations.
#[derive(snafu::Snafu)]
#[snafu(visibility(pub))]
#[snafu_virtstack::stack_trace_debug]
pub enum CodecError {
    #[snafu(display("header too short: {size} bytes (need {S3_EXTENT_HEADER_SIZE})"))]
    HeaderTooShort {
        size: usize,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("bad magic: {magic:#010x} (expected {S3_EXTENT_MAGIC:#010x})"))]
    BadMagic {
        magic: u32,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("unsupported version: {version} (expected {S3_EXTENT_VERSION})"))]
    UnsupportedVersion {
        version: u16,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("unsupported compression tag: {tag}"))]
    UnsupportedCompression {
        tag: u8,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("unknown compression name: {name:?} (expected none/zstd/lz4)"))]
    UnknownCompressionName {
        name: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("decompression failed: {message}"))]
    DecompressFailed {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("corrupt S3 extent data: {message}"))]
    CorruptData {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{Epoch, ExtentId, Offset};

    /// Helper: create a sealed extent with N records of given payloads.
    fn sealed_extent(payloads: &[&[u8]]) -> Extent {
        let extent = Extent::with_capacity(
            ExtentId(1),
            Offset(0),
            1024 * 1024, // 1 MiB
            Epoch(0),
        );
        for payload in payloads {
            extent
                .append(Bytes::copy_from_slice(payload))
                .expect("append should succeed");
        }
        extent.seal(None);
        extent
    }

    /// Helper: create a sealed extent with start_offset.
    fn sealed_extent_at(start_offset: u64, payloads: &[&[u8]]) -> Extent {
        let extent =
            Extent::with_capacity(ExtentId(1), Offset(start_offset), 1024 * 1024, Epoch(0));
        for payload in payloads {
            extent
                .append(Bytes::copy_from_slice(payload))
                .expect("append should succeed");
        }
        extent.seal(None);
        extent
    }

    /// Verify CRC32 over index + data in encoded bytes.
    fn verify_crc32(encoded: &[u8], header: &S3ExtentHeader) {
        let index_and_data = &encoded[S3_EXTENT_HEADER_SIZE..];
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(index_and_data);
        assert_eq!(header.crc32, hasher.finalize(), "CRC32 mismatch");
    }

    /// Decompress a single chunk from encoded bytes.
    fn decompress_chunk(encoded: &[u8], header: &S3ExtentHeader, chunk_idx: u32) -> Vec<u8> {
        let data_start = header.data_offset();
        let idx_base = S3_EXTENT_HEADER_SIZE + chunk_idx as usize * 4;
        let chunk_byte_start =
            u32::from_be_bytes(encoded[idx_base..idx_base + 4].try_into().unwrap()) as usize;
        let chunk_byte_end = if chunk_idx + 1 < header.chunk_count {
            let next_base = idx_base + 4;
            u32::from_be_bytes(encoded[next_base..next_base + 4].try_into().unwrap()) as usize
        } else {
            header.data_size as usize
        };
        let stored = &encoded[data_start + chunk_byte_start..data_start + chunk_byte_end];
        let compressed = if header.has_chunk_crc32() {
            let expected = u32::from_be_bytes(stored[0..4].try_into().unwrap());
            let body = &stored[4..];
            assert_eq!(crc32fast::hash(body), expected, "chunk CRC32 mismatch");
            body
        } else {
            stored
        };
        header
            .compression
            .decompress(compressed, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES)
            .expect("decompress should succeed")
    }

    // ── Header tests ────────────────────────────────────────────────────────

    #[test]
    fn header_encode_decode_round_trip() {
        let header = S3ExtentHeader {
            magic: S3_EXTENT_MAGIC,
            version: S3_EXTENT_VERSION,
            flags: 0,
            stream_id: 42,
            start_offset: 1000,
            end_offset: 2000,
            record_count: 1000,
            index_interval: S3_INDEX_INTERVAL,
            chunk_count: 16,
            data_size: 50000,
            crc32: 0xDEADBEEF,
            compression: Compression::None,
            min_timestamp_ms: 1_764_580_000_000,
            max_timestamp_ms: 1_764_580_060_000,
        };

        let encoded = header.encode();
        assert_eq!(encoded.len(), S3_EXTENT_HEADER_SIZE);

        let decoded = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header, decoded);
    }

    #[test]
    fn header_compression_field_round_trip() {
        for comp in [Compression::None, Compression::Zstd, Compression::Lz4] {
            let header = S3ExtentHeader {
                magic: S3_EXTENT_MAGIC,
                version: S3_EXTENT_VERSION,
                flags: 0,
                stream_id: 1,
                start_offset: 0,
                end_offset: 100,
                record_count: 100,
                index_interval: S3_INDEX_INTERVAL,
                chunk_count: 2,
                data_size: 5000,
                crc32: 0,
                compression: comp,
                min_timestamp_ms: 10,
                max_timestamp_ms: 20,
            };
            let buf = header.encode();
            let decoded = S3ExtentHeader::decode(&buf).unwrap();
            assert_eq!(
                decoded.compression, comp,
                "compression round-trip for {comp:?}"
            );
        }
    }

    #[test]
    fn header_decode_bad_magic() {
        let mut buf = [0u8; S3_EXTENT_HEADER_SIZE];
        buf[0..4].copy_from_slice(&0xBAD_u32.to_be_bytes());
        assert!(matches!(
            S3ExtentHeader::decode(&buf),
            Err(CodecError::BadMagic { .. })
        ));
    }

    #[test]
    fn header_decode_too_short() {
        let buf = [0u8; 32];
        assert!(matches!(
            S3ExtentHeader::decode(&buf),
            Err(CodecError::HeaderTooShort { .. })
        ));
    }

    #[test]
    fn s3_key_format() {
        let key = s3_key("default", StreamId(42), 1000, 2000);
        assert_eq!(key, "default/data/42/1000_2000.dat");
    }

    // ── Compression::None tests ─────────────────────────────────────────────

    #[test]
    fn encode_empty_extent_no_compression() {
        let extent = sealed_extent(&[]);
        let encoded = encode_extent(StreamId(1), &extent, Compression::None);

        // Should be just the header (no index, no data).
        assert_eq!(encoded.len(), S3_EXTENT_HEADER_SIZE);

        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.record_count, 0);
        assert_eq!(header.chunk_count, 0);
        assert_eq!(header.data_size, 0);
        assert_eq!(header.start_offset, 0);
        assert_eq!(header.end_offset, 0);
        assert_eq!(header.compression, Compression::None);
    }

    #[test]
    fn encode_small_extent_no_compression() {
        // 3 records — fewer than index_interval (64), so 1 chunk.
        let extent = sealed_extent(&[b"aaa", b"bbb", b"ccc"]);
        let encoded = encode_extent(StreamId(5), &extent, Compression::None);

        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.stream_id, 5);
        assert_eq!(header.record_count, 3);
        assert_eq!(header.chunk_count, 1); // ceil(3/64) = 1
        assert_eq!(header.start_offset, 0);
        assert_eq!(header.end_offset, 3);
        assert_eq!(header.compression, Compression::None);

        // With no compression: 4-byte chunk CRC32 prefix + 3 records x (12 + 3) = 49
        assert!(header.has_chunk_crc32());
        assert_eq!(header.data_size, 4 + 45);

        // Total: 80 header + 4 offset index + 8 ts index + 49 data = 141
        assert_eq!(encoded.len(), 80 + 4 + 8 + 4 + 45);

        // First chunk index entry should be 0.
        let idx0 = u32::from_be_bytes(encoded[80..84].try_into().unwrap());
        assert_eq!(idx0, 0);

        verify_crc32(&encoded, &header);

        // Decompress chunk 0 and verify it matches raw data.
        let decompressed = decompress_chunk(&encoded, &header, 0);
        assert_eq!(decompressed.len(), 45);
    }

    #[test]
    fn encode_extent_multiple_chunks_no_compression() {
        // 200 records — ceil(200/64) = 4 chunks.
        let payloads: Vec<Vec<u8>> = (0..200)
            .map(|i| format!("record-{i:04}").into_bytes())
            .collect();
        let payload_refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();
        let extent = sealed_extent(&payload_refs);
        let encoded = encode_extent(StreamId(10), &extent, Compression::None);

        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.record_count, 200);
        assert_eq!(header.chunk_count, 4);
        assert_eq!(header.end_offset, 200);
        assert_eq!(header.compression, Compression::None);

        verify_crc32(&encoded, &header);

        // Verify each chunk decompresses to the correct records.
        for chunk_idx in 0..4u32 {
            let decompressed = decompress_chunk(&encoded, &header, chunk_idx);
            let first_seq = chunk_idx * S3_INDEX_INTERVAL;

            // Read the first record from the decompressed chunk (12B header).
            let len = u32::from_be_bytes(decompressed[0..4].try_into().unwrap()) as usize;
            let record = &decompressed[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + len];
            let expected = format!("record-{first_seq:04}");
            assert_eq!(
                record,
                expected.as_bytes(),
                "chunk {chunk_idx} first record"
            );
        }
    }

    #[test]
    fn encode_extent_with_nonzero_start_offset() {
        let extent = sealed_extent_at(500, &[b"hello", b"world"]);
        let encoded = encode_extent(StreamId(7), &extent, Compression::None);

        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.start_offset, 500);
        assert_eq!(header.end_offset, 502);
        assert_eq!(header.record_count, 2);
    }

    #[test]
    fn data_offset_and_index_offset() {
        let header = S3ExtentHeader {
            magic: S3_EXTENT_MAGIC,
            version: S3_EXTENT_VERSION,
            flags: 0,
            stream_id: 1,
            start_offset: 0,
            end_offset: 256,
            record_count: 256,
            index_interval: S3_INDEX_INTERVAL,
            chunk_count: 4,
            data_size: 10000,
            crc32: 0,
            compression: Compression::None,
            min_timestamp_ms: 1000,
            max_timestamp_ms: 2000,
        };

        assert_eq!(header.index_offset(), 80);
        assert_eq!(header.timestamp_index_offset(), 80 + 4 * 4);
        assert_eq!(header.data_offset(), 80 + 4 * 12); // 80 + 48 = 128
    }

    // ── Compression tests ───────────────────────────────────────────────────

    #[test]
    fn encode_extent_zstd_compression() {
        let payloads: Vec<Vec<u8>> = (0..200)
            .map(|i| format!("record-{i:04}-padding-data-for-compression").into_bytes())
            .collect();
        let payload_refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();
        let extent = sealed_extent(&payload_refs);

        let encoded = encode_extent(StreamId(20), &extent, Compression::Zstd);
        let header = S3ExtentHeader::decode(&encoded).unwrap();

        assert_eq!(header.record_count, 200);
        assert_eq!(header.chunk_count, 4);
        assert_eq!(header.compression, Compression::Zstd);

        // Compressed data should be smaller than raw.
        let raw_encoded = encode_extent(StreamId(20), &extent, Compression::None);
        let raw_header = S3ExtentHeader::decode(&raw_encoded).unwrap();
        assert!(
            header.data_size < raw_header.data_size,
            "zstd should compress: {} vs {} raw",
            header.data_size,
            raw_header.data_size,
        );

        verify_crc32(&encoded, &header);

        // Decompress each chunk and verify first record.
        for chunk_idx in 0..4u32 {
            let decompressed = decompress_chunk(&encoded, &header, chunk_idx);
            let first_seq = chunk_idx * S3_INDEX_INTERVAL;
            let len = u32::from_be_bytes(decompressed[0..4].try_into().unwrap()) as usize;
            let record = &decompressed[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + len];
            let expected = format!("record-{first_seq:04}-padding-data-for-compression");
            assert_eq!(record, expected.as_bytes(), "zstd chunk {chunk_idx}");
        }
    }

    #[test]
    fn encode_extent_lz4_compression() {
        let payloads: Vec<Vec<u8>> = (0..200)
            .map(|i| format!("record-{i:04}-padding-data-for-compression").into_bytes())
            .collect();
        let payload_refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();
        let extent = sealed_extent(&payload_refs);

        let encoded = encode_extent(StreamId(30), &extent, Compression::Lz4);
        let header = S3ExtentHeader::decode(&encoded).unwrap();

        assert_eq!(header.record_count, 200);
        assert_eq!(header.chunk_count, 4);
        assert_eq!(header.compression, Compression::Lz4);

        // Compressed should be smaller than raw.
        let raw_encoded = encode_extent(StreamId(30), &extent, Compression::None);
        let raw_header = S3ExtentHeader::decode(&raw_encoded).unwrap();
        assert!(
            header.data_size < raw_header.data_size,
            "lz4 should compress: {} vs {} raw",
            header.data_size,
            raw_header.data_size,
        );

        verify_crc32(&encoded, &header);

        // Decompress each chunk and verify first record.
        for chunk_idx in 0..4u32 {
            let decompressed = decompress_chunk(&encoded, &header, chunk_idx);
            let first_seq = chunk_idx * S3_INDEX_INTERVAL;
            let len = u32::from_be_bytes(decompressed[0..4].try_into().unwrap()) as usize;
            let record = &decompressed[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + len];
            let expected = format!("record-{first_seq:04}-padding-data-for-compression");
            assert_eq!(record, expected.as_bytes(), "lz4 chunk {chunk_idx}");
        }
    }

    #[test]
    fn encode_small_extent_zstd() {
        // 3 records, single chunk — should still compress/decompress correctly.
        let extent = sealed_extent(&[b"aaa", b"bbb", b"ccc"]);
        let encoded = encode_extent(StreamId(5), &extent, Compression::Zstd);

        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.record_count, 3);
        assert_eq!(header.chunk_count, 1);
        assert_eq!(header.compression, Compression::Zstd);

        verify_crc32(&encoded, &header);

        let decompressed = decompress_chunk(&encoded, &header, 0);
        // Raw: 3 records x (12 + 3) = 45 bytes.
        assert_eq!(decompressed.len(), 45);
    }

    #[test]
    fn compression_from_config() {
        assert_eq!(Compression::from_config("none").unwrap(), Compression::None);
        assert_eq!(Compression::from_config("").unwrap(), Compression::None);
        assert_eq!(Compression::from_config("zstd").unwrap(), Compression::Zstd);
        assert_eq!(Compression::from_config("ZSTD").unwrap(), Compression::Zstd);
        assert_eq!(Compression::from_config("lz4").unwrap(), Compression::Lz4);
        assert_eq!(Compression::from_config("LZ4").unwrap(), Compression::Lz4);
        assert!(Compression::from_config("brotli").is_err());
    }

    #[test]
    fn compression_from_u8_round_trip() {
        for val in 0..=2u8 {
            let comp = Compression::from_u8(val).unwrap();
            assert_eq!(comp as u8, val);
        }
        assert!(Compression::from_u8(3).is_err());
        assert!(Compression::from_u8(255).is_err());
    }

    // ── encode_extent_range tests ────────────────────────────────────────────

    #[test]
    fn encode_extent_range_full_data() {
        // Extent has exactly end_offset - start_offset records → canonical
        let extent = sealed_extent(&[b"aaa", b"bbb", b"ccc"]);
        let (encoded, actual_end) = encode_extent_range(StreamId(1), &extent, Compression::None, 3);
        assert_eq!(actual_end, 3); // canonical
        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.start_offset, 0);
        assert_eq!(header.end_offset, 3);
        assert_eq!(header.record_count, 3);
        verify_crc32(&encoded, &header);
    }

    #[test]
    fn encode_extent_range_more_local_data() {
        // Extent has 5 records, request only 3 → trims, canonical
        let extent = sealed_extent(&[b"a", b"b", b"c", b"d", b"e"]);
        let (encoded, actual_end) = encode_extent_range(StreamId(1), &extent, Compression::None, 3);
        assert_eq!(actual_end, 3);
        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.record_count, 3);
        assert_eq!(header.end_offset, 3);
        verify_crc32(&encoded, &header);
    }

    #[test]
    fn encode_extent_range_less_local_data() {
        // Extent has 3 records, request 5 → partial, actual_end < requested
        let extent = sealed_extent(&[b"a", b"b", b"c"]);
        let (encoded, actual_end) = encode_extent_range(StreamId(1), &extent, Compression::None, 5);
        assert_eq!(actual_end, 3); // partial: only 3 records available
        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.record_count, 3);
        assert_eq!(header.end_offset, 3);
        verify_crc32(&encoded, &header);
    }

    #[test]
    fn encode_extent_range_zero_records() {
        // end_offset == start_offset → empty
        let extent = sealed_extent(&[b"a", b"b"]);
        let (encoded, actual_end) = encode_extent_range(StreamId(1), &extent, Compression::None, 0);
        assert_eq!(actual_end, 0);
        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.record_count, 0);
        assert_eq!(header.end_offset, 0);
    }

    #[test]
    fn encode_extent_range_nonzero_start() {
        // start_offset=100, 3 records, request end_offset=103 → canonical
        let extent = sealed_extent_at(100, &[b"x", b"y", b"z"]);
        let (encoded, actual_end) =
            encode_extent_range(StreamId(5), &extent, Compression::None, 103);
        assert_eq!(actual_end, 103);
        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.start_offset, 100);
        assert_eq!(header.end_offset, 103);
        assert_eq!(header.record_count, 3);
        verify_crc32(&encoded, &header);
    }

    #[test]
    fn encode_extent_range_partial_key_differs() {
        // When local < requested, S3 key uses actual_end (partial key)
        // which differs from the canonical key using requested end
        let extent = sealed_extent(&[b"a", b"b"]);
        let (_, actual_end) = encode_extent_range(StreamId(42), &extent, Compression::None, 5);
        let canonical_key = s3_key("ns", StreamId(42), 0, 5);
        let partial_key = s3_key("ns", StreamId(42), 0, actual_end);
        assert_ne!(canonical_key, partial_key);
        assert_eq!(actual_end, 2);
        assert!(canonical_key.contains("0_5.dat"));
        assert!(partial_key.contains("0_2.dat"));
    }

    #[test]
    fn recycled_extent_stale_index_does_not_truncate_or_panic_s3_flush() {
        // Regression test for blocking.md #4:
        // Gen 1 writes 20 small records; Gen 2 reuses the arena via reset() and
        // writes 5 larger records (stale index[5] < Gen 2 committed bytes -> previously
        // silently truncated S3 object!); Gen 3 writes 3 tiny records (stale index[3]
        // > Gen 3 committed bytes -> previously panicked inside full_data.slice!).
        let mut ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        for i in 0..20u32 {
            ext.append(Bytes::from(format!("g1-{i:07}"))).unwrap();
        }
        ext.seal(None);

        // Gen 2: 5 larger records (200B each) -> total 1020B; Gen 1's index[5] was ~70B!
        ext.reset(ExtentId(2), Offset(20), Epoch(0));
        for i in 0..5u32 {
            ext.append(Bytes::from(vec![b'A' + i as u8; 200])).unwrap();
        }
        ext.seal(None);
        assert_eq!(
            ext.index_lookup(5),
            None,
            "index_lookup past committed_count must return None on recycled extent"
        );
        let snap2 = ExtentFlushSnapshot::from_extent(StreamId(1), &ext, 25);
        assert_eq!(snap2.record_count, 5);
        assert_eq!(snap2.data.len(), 5 * (RECORD_HEADER_SIZE + 200));
        let encoded2 = snap2.encode(Compression::None);
        let header2 = S3ExtentHeader::decode(&encoded2).unwrap();
        let idx2 = decode_chunk_index(&header2, &encoded2[header2.index_offset()..]).unwrap();
        let (s, e) = chunk_byte_range(&header2, &idx2, 0).unwrap();
        let recs2 = decode_chunk_records(
            Compression::None,
            &encoded2[s..e],
            DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
            header2.has_chunk_crc32(),
        )
        .unwrap();
        assert_eq!(recs2.len(), 5);
        for (i, rec) in recs2.iter().enumerate() {
            assert_eq!(rec.payload.as_ref(), vec![b'A' + i as u8; 200].as_slice());
        }

        // Gen 3: 3 tiny records (4B each) -> total 48B; Gen 2's index[3] was 636B > 48B!
        ext.reset(ExtentId(3), Offset(25), Epoch(0));
        for i in 0..3u32 {
            ext.append(Bytes::from(format!("t{i:03}"))).unwrap();
        }
        ext.seal(None);
        assert_eq!(ext.index_lookup(3), None);
        let snap3 = ExtentFlushSnapshot::from_extent(StreamId(1), &ext, 28);
        assert_eq!(snap3.record_count, 3);
        assert_eq!(snap3.data.len(), 3 * (RECORD_HEADER_SIZE + 4));
        let encoded3 = snap3.encode(Compression::Lz4);
        let header3 = S3ExtentHeader::decode(&encoded3).unwrap();
        let idx3 = decode_chunk_index(&header3, &encoded3[header3.index_offset()..]).unwrap();
        let (s3, e3) = chunk_byte_range(&header3, &idx3, 0).unwrap();
        let recs3 = decode_chunk_records(
            Compression::Lz4,
            &encoded3[s3..e3],
            DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
            header3.has_chunk_crc32(),
        )
        .unwrap();
        assert_eq!(recs3.len(), 3);
        assert_eq!(recs3[0].payload.as_ref(), b"t000");
        assert_eq!(recs3[2].payload.as_ref(), b"t002");
    }

    #[test]
    fn v3_chunk_max_timestamps_round_trip() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(100), 1024 * 1024, Epoch(0));
        for i in 0..150u64 {
            ext.append_with_timestamp(Bytes::from(format!("m-{i}")), 10_000 + i * 10)
                .unwrap();
        }
        ext.seal(None);
        let encoded = encode_extent(StreamId(1), &ext, Compression::Zstd);
        let header = S3ExtentHeader::decode(&encoded).unwrap();
        assert_eq!(header.version, 3);
        assert_eq!(header.min_timestamp_ms, 10_000);
        assert_eq!(header.max_timestamp_ms, 10_000 + 149 * 10);
        assert_eq!(header.chunk_count, 3);
        let ts_idx =
            decode_chunk_max_timestamps(&header, &encoded[header.timestamp_index_offset()..])
                .unwrap();
        // Chunks: [0..64) -> last=63, [64..128) -> last=127, [128..150) -> last=149.
        assert_eq!(ts_idx, vec![10_000 + 630, 10_000 + 1270, 10_000 + 1490]);
    }
}

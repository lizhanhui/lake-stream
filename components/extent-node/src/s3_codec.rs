//! S3 extent file codec (v4): RocksDB BlockBasedTable-inspired SST format with
//! byte-targeted Data Blocks, 5-byte block trailers, dual sparse indices
//! (Kafka offset index + max-timestamp time index), and a fixed 128-byte EOF footer.
//!
//! ## File Layout (v4)
//!
//! ```text
//! ┌─ Data Section [0 .. footer.data_size) ───────────────────────────────────┐
//! │  Data Block 0:     [compressed_or_raw_records][compression: u8][crc: u32]│
//! │  Data Block 1:     [compressed_or_raw_records][compression: u8][crc: u32]│
//! │  ...                                                                     │
//! │  Uncompressed:     [len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]... │
//! ├─ Sparse Index & Meta Section [footer.data_size .. file_size - 128) ──────┤
//! │  Offset Index Block (Kafka sparse .index):                               │
//! │    uncompressed: B × [rel_offset: u32 BE][block_offset: u64 BE]          │
//! │    stored:       [entries][compression: u8][crc32: u32 BE]               │
//! │  Time Index Block (sparse .timeindex):                                   │
//! │    uncompressed: B × [block_max_timestamp_ms: u64 BE]                    │
//! │    stored:       [entries][compression: u8][crc32: u32 BE]               │
//! │  Optional Meta Block (reserved; present when meta_block_handle.size > 0) │
//! ├─ Fixed Footer [file_size - 128 .. file_size) (128 bytes) ────────────────┤
//! │  stream_id, start_offset, end_offset, first_timestamp_ms, max_timestamp_ms,│
//! │  file_size, data_size, offset_span, entry_count, block_count,            │
//! │  target_block_size, offset_index_handle, time_index_handle,              │
//! │  meta_block_handle, default_compression, checksum_type(1), flags,        │
//! │  reserved, version(4), footer_crc32, magic("LKSTSEXT")                   │
//! └──────────────────────────────────────────────────────────────────────────┘
//! ```

use bytes::Bytes;
use common::types::StreamId;

mod decode;
mod encode;
#[cfg(test)]
mod tests;

pub use self::decode::{
    data_block_byte_range, data_block_offset_span, decode_data_block_records,
    decode_data_block_records_exact, decode_offset_index, decode_producer_state_meta_block,
    decode_time_index,
};
pub use self::encode::{ExtentFlushSnapshot, encode_extent, encode_extent_range};
/// 8-byte footer magic identifying a v4 Lake Stream S3 extent SST file: `"LKSTSEXT"` in ASCII.
pub const S3_EXTENT_FOOTER_MAGIC: u64 = 0x4C4B_5354_5345_5854;

/// Current S3 extent file format version (v4: RocksDB-style SST footer + dual sparse indices
/// with universal 16-byte variable-stride entry framing).
pub const S3_EXTENT_VERSION: u16 = 4;

/// Fixed footer size at EOF in bytes.
pub const S3_EXTENT_FOOTER_SIZE: usize = 128;

/// Uniform RocksDB-style block trailer size: `[compression_type: u8][crc32: u32 BE]`.
pub const BLOCK_TRAILER_SIZE: usize = 5;

/// Checksum algorithm tag stored in `S3ExtentFooter::checksum_type` (`1` = CRC32 via `crc-fast`).
pub const S3_CHECKSUM_CRC32: u8 = 1;

/// Default uncompressed target size for each Data Block (128 KiB).
///
/// Caps a 256 MiB extent at `<= 2,048` blocks even on tiny 32-byte records so both
/// sparse indices + 128 B footer always fit inside a single 64 KiB suffix GET.
pub const DEFAULT_S3_DATA_BLOCK_BYTES: usize = 128 * 1024;

/// Uncompressed entry size of `OffsetIndexBlock`: `[rel_offset: u32 BE][block_offset: u64 BE]`.
pub const OFFSET_INDEX_ENTRY_SIZE: usize = 12;

/// Uncompressed entry size of `TimeIndexBlock`: `[max_timestamp_ms: u64 BE]`.
pub const TIME_INDEX_ENTRY_SIZE: usize = 8;

/// Minimum raw index block byte size before attempting compression.
const MIN_COMPRESS_INDEX_BYTES: usize = 256;

/// Maximum decompressed size accepted for a single Data Block (256 MiB, matching
/// `DEFAULT_MAX_EXTENT_CAPACITY` so any single record that fits in an extent
/// is guaranteed readable after flush & eviction).
pub const DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES: usize = 256 * 1024 * 1024;

/// A single decompressed entry cached by `S3ReadCache`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedRecord {
    /// Entry base logical offset relative to `footer.start_offset`.
    pub rel_offset: u32,
    /// Number of logical offsets spanned by this entry (`>= 1`).
    pub offset_span: u32,
    /// Entry timestamp (Unix epoch ms).
    pub timestamp_ms: u64,
    /// Zero-copy slice into the decompressed Data Block buffer.
    pub payload: Bytes,
}

// ── Compression ─────────────────────────────────────────────────────────────

/// Compression algorithm for S3 extent SST blocks.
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
            Compression::Lz4 => lz4::block::compress(data, None, true).expect("lz4 compress"),
        }
    }

    pub fn decompress(
        &self,
        data: &[u8],
        max_decompressed_size: usize,
    ) -> Result<Vec<u8>, CodecError> {
        match self {
            Compression::None => {
                if data.len() > max_decompressed_size {
                    return Err(DecompressFailedSnafu {
                        message: format!(
                            "uncompressed block size {} exceeds limit {}",
                            data.len(),
                            max_decompressed_size
                        ),
                    }
                    .build());
                }
                Ok(data.to_vec())
            }
            Compression::Zstd => {
                // `zstd::bulk::compress` writes the exact uncompressed content size in the
                // Zstd frame header; read it first so we allocate ~128 KiB instead of 256 MiB.
                match zstd::zstd_safe::get_frame_content_size(data) {
                    Ok(Some(content_size)) => {
                        let exact = usize::try_from(content_size).map_err(|_| {
                            DecompressFailedSnafu {
                                message: format!("zstd frame size {content_size} overflows usize"),
                            }
                            .build()
                        })?;
                        if exact > max_decompressed_size {
                            return Err(DecompressFailedSnafu {
                                message: format!(
                                    "zstd decompressed size {exact} exceeds limit {max_decompressed_size}"
                                ),
                            }
                            .build());
                        }
                        zstd::bulk::decompress(data, exact).map_err(|e| {
                            DecompressFailedSnafu {
                                message: format!("zstd: {e}"),
                            }
                            .build()
                        })
                    }
                    Ok(None) => {
                        use std::io::Read as _;
                        let decoder = zstd::stream::read::Decoder::new(data).map_err(|e| {
                            DecompressFailedSnafu {
                                message: format!("zstd stream init: {e}"),
                            }
                            .build()
                        })?;
                        let mut out = Vec::new();
                        decoder
                            .take(max_decompressed_size.saturating_add(1) as u64)
                            .read_to_end(&mut out)
                            .map_err(|e| {
                                DecompressFailedSnafu {
                                    message: format!("zstd stream: {e}"),
                                }
                                .build()
                            })?;
                        if out.len() > max_decompressed_size {
                            return Err(DecompressFailedSnafu {
                                message: format!(
                                    "zstd decompressed size exceeds limit {max_decompressed_size}"
                                ),
                            }
                            .build());
                        }
                        Ok(out)
                    }
                    Err(_) => Err(DecompressFailedSnafu {
                        message: "zstd: invalid frame header".to_string(),
                    }
                    .build()),
                }
            }
            Compression::Lz4 => {
                // LZ4 blocks store a 4-byte LE uncompressed length prefix (`prepend_size = true`)
                // so decompression allocates the exact block size instead of `max_decompressed_size`.
                if data.len() < 4 {
                    return Err(DecompressFailedSnafu {
                        message: format!(
                            "lz4 block too short for 4-byte size prefix: {} bytes",
                            data.len()
                        ),
                    }
                    .build());
                }
                let uncompressed_len = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
                if uncompressed_len > max_decompressed_size {
                    return Err(DecompressFailedSnafu {
                        message: format!(
                            "lz4 decompressed size {uncompressed_len} exceeds limit {max_decompressed_size}"
                        ),
                    }
                    .build());
                }
                lz4::block::decompress(data, None).map_err(|e| {
                    DecompressFailedSnafu {
                        message: format!("lz4: {e}"),
                    }
                    .build()
                })
            }
        }
    }
}

// ── Block Handle & Sparse Index Types ───────────────────────────────────────

/// Byte pointer to a block stored inside an S3 extent SST object.
///
/// `size` includes the trailing 5-byte block trailer (`[compression_type: u8][crc32: u32 BE]`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u32,
}

impl BlockHandle {
    #[inline]
    pub const fn new(offset: u64, size: u32) -> Self {
        Self { offset, size }
    }

    /// Exclusive byte offset immediately following this block.
    #[inline]
    pub fn end_offset(&self) -> Option<u64> {
        self.offset.checked_add(self.size as u64)
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.size == 0
    }
}

/// Single entry in the Kafka-style sparse offset index (`OffsetIndexBlock`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetIndexEntry {
    /// First logical record offset of this Data Block relative to `footer.start_offset`.
    pub rel_offset: u32,
    /// Byte offset of this Data Block from byte `0` of the S3 object.
    pub block_offset: u64,
}

// ── Footer ──────────────────────────────────────────────────────────────────

/// Fixed 128-byte SST footer located at `[file_size - 128 .. file_size)`.
///
/// Layout (all multi-byte integers big-endian):
/// ```text
/// offset    field                 type
///   0..8    stream_id             u64
///   8..16   start_offset          u64
///  16..24   end_offset            u64
///  24..32   first_timestamp_ms      u64
///  32..40   max_timestamp_ms      u64
///  40..48   file_size             u64
///  48..56   data_size             u64
///  56..60   offset_span           u32   (end_offset - start_offset)
///  60..64   entry_count           u32   (stored entries <= offset_span)
///  64..68   block_count           u32   (<= entry_count)
///  68..72   target_block_size     u32
///  72..80   offset_index_offset   u64
///  80..84   offset_index_size     u32
///  84..92   time_index_offset     u64
///  92..96   time_index_size       u32
///  96..104  meta_block_offset     u64
/// 104..108  meta_block_size       u32
/// 108..109  default_compression   u8
/// 109..110  checksum_type         u8    (1 = CRC32)
/// 110..112  flags                 u16   (reserved; 0)
/// 112..114  _reserved             [u8; 2]
/// 114..116  version               u16   (4)
/// 116..120  footer_crc32          u32   (CRC32 over bytes 0..116)
/// 120..128  magic                 u64   (0x4C4B5354_53455854 "LKSTSEXT")
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3ExtentFooter {
    pub stream_id: u64,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub file_size: u64,
    pub data_size: u64,
    pub offset_span: u32,
    pub entry_count: u32,
    pub block_count: u32,
    pub target_block_size: u32,
    pub offset_index_handle: BlockHandle,
    pub time_index_handle: BlockHandle,
    pub meta_block_handle: BlockHandle,
    pub default_compression: Compression,
    pub checksum_type: u8,
    pub flags: u16,
    pub version: u16,
    pub footer_crc32: u32,
    pub magic: u64,
}

impl S3ExtentFooter {
    fn encode_body(&self, buf: &mut [u8; S3_EXTENT_FOOTER_SIZE]) {
        buf[0..8].copy_from_slice(&self.stream_id.to_be_bytes());
        buf[8..16].copy_from_slice(&self.start_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&self.end_offset.to_be_bytes());
        buf[24..32].copy_from_slice(&self.first_timestamp_ms.to_be_bytes());
        buf[32..40].copy_from_slice(&self.max_timestamp_ms.to_be_bytes());
        buf[40..48].copy_from_slice(&self.file_size.to_be_bytes());
        buf[48..56].copy_from_slice(&self.data_size.to_be_bytes());
        buf[56..60].copy_from_slice(&self.offset_span.to_be_bytes());
        buf[60..64].copy_from_slice(&self.entry_count.to_be_bytes());
        buf[64..68].copy_from_slice(&self.block_count.to_be_bytes());
        buf[68..72].copy_from_slice(&self.target_block_size.to_be_bytes());
        buf[72..80].copy_from_slice(&self.offset_index_handle.offset.to_be_bytes());
        buf[80..84].copy_from_slice(&self.offset_index_handle.size.to_be_bytes());
        buf[84..92].copy_from_slice(&self.time_index_handle.offset.to_be_bytes());
        buf[92..96].copy_from_slice(&self.time_index_handle.size.to_be_bytes());
        buf[96..104].copy_from_slice(&self.meta_block_handle.offset.to_be_bytes());
        buf[104..108].copy_from_slice(&self.meta_block_handle.size.to_be_bytes());
        buf[108] = self.default_compression as u8;
        buf[109] = self.checksum_type;
        buf[110..112].copy_from_slice(&self.flags.to_be_bytes());
        // bytes 112..114 are reserved (zeroed)
        buf[114..116].copy_from_slice(&self.version.to_be_bytes());
    }

    /// Compute the CRC32 over footer bytes `[0..116]`.
    pub fn compute_crc32(&self) -> u32 {
        let mut buf = [0u8; S3_EXTENT_FOOTER_SIZE];
        self.encode_body(&mut buf);
        crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &buf[..116]) as u32
    }

    /// Encode this footer into a fixed 128-byte array, computing `footer_crc32`
    /// over bytes `[0..116]` automatically.
    pub fn encode(&self) -> [u8; S3_EXTENT_FOOTER_SIZE] {
        let mut buf = [0u8; S3_EXTENT_FOOTER_SIZE];
        self.encode_body(&mut buf);
        let crc32 = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &buf[..116]) as u32;
        buf[116..120].copy_from_slice(&crc32.to_be_bytes());
        buf[120..128].copy_from_slice(&self.magic.to_be_bytes());
        buf
    }

    /// Decode and validate a 128-byte footer from the tail of `buf`.
    pub fn decode(buf: &[u8]) -> Result<Self, CodecError> {
        if buf.len() < S3_EXTENT_FOOTER_SIZE {
            return Err(FooterTooShortSnafu { size: buf.len() }.build());
        }
        let f = &buf[buf.len() - S3_EXTENT_FOOTER_SIZE..];

        let magic = u64::from_be_bytes(f[120..128].try_into().unwrap());
        if magic != S3_EXTENT_FOOTER_MAGIC {
            return Err(BadMagicSnafu { magic }.build());
        }

        let version = u16::from_be_bytes(f[114..116].try_into().unwrap());
        if version != S3_EXTENT_VERSION {
            return Err(UnsupportedVersionSnafu { version }.build());
        }

        let footer_crc32 = u32::from_be_bytes(f[116..120].try_into().unwrap());
        let actual_crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &f[..116]) as u32;
        if actual_crc != footer_crc32 {
            return Err(CorruptDataSnafu {
                message: format!(
                    "footer CRC32 mismatch: expected={footer_crc32:#010x}, actual={actual_crc:#010x}"
                ),
            }
            .build());
        }

        let checksum_type = f[109];
        if checksum_type != S3_CHECKSUM_CRC32 {
            return Err(CorruptDataSnafu {
                message: format!("unsupported footer checksum_type: {checksum_type}"),
            }
            .build());
        }

        let default_compression = Compression::from_u8(f[108])?;
        let stream_id = u64::from_be_bytes(f[0..8].try_into().unwrap());
        let start_offset = u64::from_be_bytes(f[8..16].try_into().unwrap());
        let end_offset = u64::from_be_bytes(f[16..24].try_into().unwrap());
        let first_timestamp_ms = u64::from_be_bytes(f[24..32].try_into().unwrap());
        let max_timestamp_ms = u64::from_be_bytes(f[32..40].try_into().unwrap());
        let file_size = u64::from_be_bytes(f[40..48].try_into().unwrap());
        let data_size = u64::from_be_bytes(f[48..56].try_into().unwrap());
        let offset_span = u32::from_be_bytes(f[56..60].try_into().unwrap());
        let entry_count = u32::from_be_bytes(f[60..64].try_into().unwrap());
        let block_count = u32::from_be_bytes(f[64..68].try_into().unwrap());
        let target_block_size = u32::from_be_bytes(f[68..72].try_into().unwrap());
        let offset_index_handle = BlockHandle {
            offset: u64::from_be_bytes(f[72..80].try_into().unwrap()),
            size: u32::from_be_bytes(f[80..84].try_into().unwrap()),
        };
        let time_index_handle = BlockHandle {
            offset: u64::from_be_bytes(f[84..92].try_into().unwrap()),
            size: u32::from_be_bytes(f[92..96].try_into().unwrap()),
        };
        let meta_block_handle = BlockHandle {
            offset: u64::from_be_bytes(f[96..104].try_into().unwrap()),
            size: u32::from_be_bytes(f[104..108].try_into().unwrap()),
        };
        let flags = u16::from_be_bytes(f[110..112].try_into().unwrap());

        let footer = Self {
            stream_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            file_size,
            data_size,
            offset_span,
            entry_count,
            block_count,
            target_block_size,
            offset_index_handle,
            time_index_handle,
            meta_block_handle,
            default_compression,
            checksum_type,
            flags,
            version,
            footer_crc32,
            magic,
        };
        footer.validate_layout()?;
        Ok(footer)
    }

    fn validate_layout(&self) -> Result<(), CodecError> {
        let footer_size_u64 = S3_EXTENT_FOOTER_SIZE as u64;
        if self.file_size < footer_size_u64 {
            return Err(CorruptDataSnafu {
                message: format!("footer file_size {} < {}", self.file_size, footer_size_u64),
            }
            .build());
        }
        if self.start_offset.checked_add(self.offset_span as u64) != Some(self.end_offset) {
            return Err(CorruptDataSnafu {
                message: format!(
                    "footer offset range mismatch: start={} + offset_span={} != end={}",
                    self.start_offset, self.offset_span, self.end_offset
                ),
            }
            .build());
        }
        if self.first_timestamp_ms > self.max_timestamp_ms {
            return Err(CorruptDataSnafu {
                message: format!(
                    "footer timestamps inverted: min={} > max={}",
                    self.first_timestamp_ms, self.max_timestamp_ms
                ),
            }
            .build());
        }

        let after_indices = if self.offset_span == 0 {
            if self.entry_count != 0
                || self.block_count != 0
                || self.data_size != 0
                || self.offset_index_handle != BlockHandle::default()
                || self.time_index_handle != BlockHandle::default()
                || self.meta_block_handle != BlockHandle::default()
            {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "empty extent footer must have zero entries/blocks/data/indices/meta: entry_count={}, block_count={}, data_size={}",
                        self.entry_count, self.block_count, self.data_size,
                    ),
                }
                .build());
            }
            0u64
        } else {
            if self.entry_count == 0 || self.entry_count > self.offset_span {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "invalid entry_count {} for offset_span {}",
                        self.entry_count, self.offset_span
                    ),
                }
                .build());
            }
            if self.block_count == 0 || self.block_count > self.entry_count {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "invalid block_count {} for entry_count {}",
                        self.block_count, self.entry_count
                    ),
                }
                .build());
            }
            if self.data_size < BLOCK_TRAILER_SIZE as u64 {
                return Err(CorruptDataSnafu {
                    message: format!("non-empty extent data_size too small: {}", self.data_size),
                }
                .build());
            }
            if self.offset_index_handle.offset != self.data_size
                || (self.offset_index_handle.size as usize) < BLOCK_TRAILER_SIZE
            {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "invalid offset_index_handle {:?} for data_size {}",
                        self.offset_index_handle, self.data_size
                    ),
                }
                .build());
            }
            let offset_idx_end = self.offset_index_handle.end_offset().ok_or_else(|| {
                CorruptDataSnafu {
                    message: "offset_index_handle overflow".to_string(),
                }
                .build()
            })?;
            if self.time_index_handle.offset != offset_idx_end
                || (self.time_index_handle.size as usize) < BLOCK_TRAILER_SIZE
            {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "invalid time_index_handle {:?} (expected offset {})",
                        self.time_index_handle, offset_idx_end
                    ),
                }
                .build());
            }
            self.time_index_handle.end_offset().ok_or_else(|| {
                CorruptDataSnafu {
                    message: "time_index_handle overflow".to_string(),
                }
                .build()
            })?
        };

        let expected_footer_offset = if self.meta_block_handle.size > 0 {
            if self.meta_block_handle.offset != after_indices
                || (self.meta_block_handle.size as usize) < BLOCK_TRAILER_SIZE
            {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "invalid meta_block_handle {:?} (expected offset {})",
                        self.meta_block_handle, after_indices
                    ),
                }
                .build());
            }
            self.meta_block_handle.end_offset().ok_or_else(|| {
                CorruptDataSnafu {
                    message: "meta_block_handle overflow".to_string(),
                }
                .build()
            })?
        } else {
            if self.meta_block_handle.offset != 0 {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "absent meta_block_handle has non-zero offset {}",
                        self.meta_block_handle.offset
                    ),
                }
                .build());
            }
            after_indices
        };

        let expected_file_size = expected_footer_offset
            .checked_add(footer_size_u64)
            .ok_or_else(|| {
                CorruptDataSnafu {
                    message: "file_size overflow".to_string(),
                }
                .build()
            })?;
        if self.file_size != expected_file_size {
            return Err(CorruptDataSnafu {
                message: format!(
                    "footer file_size mismatch: header says {}, layout requires {}",
                    self.file_size, expected_file_size
                ),
            }
            .build());
        }
        Ok(())
    }

    /// Byte offset where the sparse index section begins (`data_size` for non-empty extents).
    #[inline]
    pub fn indices_start_offset(&self) -> u64 {
        if self.block_count == 0 {
            self.file_size - S3_EXTENT_FOOTER_SIZE as u64
        } else {
            self.offset_index_handle.offset
        }
    }

    /// Exclusive byte offset where the sparse index section ends.
    #[inline]
    pub fn indices_end_offset(&self) -> u64 {
        if self.block_count == 0 {
            self.file_size - S3_EXTENT_FOOTER_SIZE as u64
        } else {
            self.time_index_handle.offset + self.time_index_handle.size as u64
        }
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

// ── Uniform Block Framing (5-byte RocksDB-style Trailer) ────────────────────

/// Append a single block `[contents][compression_type: u8][crc32: u32 BE]` into `out`,
/// automatically falling back to `Compression::None` if compression does not shrink `raw`.
///
/// Returns the total stored byte length appended (including the 5-byte trailer).
pub fn encode_block_into(out: &mut Vec<u8>, raw: &[u8], preferred: Compression) -> u32 {
    let start_len = out.len();
    let (actual_comp, compressed_owned) = match preferred {
        Compression::None => (Compression::None, None),
        Compression::Zstd | Compression::Lz4 => {
            let c = preferred.compress(raw);
            if c.len() < raw.len() {
                (preferred, Some(c))
            } else {
                (Compression::None, None)
            }
        }
    };
    let body: &[u8] = compressed_owned.as_deref().unwrap_or(raw);
    out.extend_from_slice(body);
    out.push(actual_comp as u8);
    let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &out[start_len..]) as u32;
    out.extend_from_slice(&crc.to_be_bytes());
    u32::try_from(out.len() - start_len).expect("encoded block exceeds u32::MAX bytes")
}

/// Verify the 5-byte trailer `[compression_type: u8][crc32: u32 BE]` and decompress
/// a stored block (Data Block or Index Block).
pub fn decode_block(stored: &[u8], max_decompressed_size: usize) -> Result<Vec<u8>, CodecError> {
    if stored.len() < BLOCK_TRAILER_SIZE {
        return Err(CorruptDataSnafu {
            message: format!(
                "block truncated before 5-byte trailer: {} bytes",
                stored.len()
            ),
        }
        .build());
    }
    let crc_pos = stored.len() - 4;
    let expected_crc = u32::from_be_bytes(stored[crc_pos..].try_into().unwrap());
    let actual_crc =
        crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &stored[..crc_pos]) as u32;
    if actual_crc != expected_crc {
        return Err(CorruptDataSnafu {
            message: format!(
                "block CRC32 mismatch: expected={expected_crc:#010x}, actual={actual_crc:#010x}"
            ),
        }
        .build());
    }
    let compression = Compression::from_u8(stored[crc_pos - 1])?;
    let body = &stored[..crc_pos - 1];
    compression.decompress(body, max_decompressed_size)
}

// ── Errors ──────────────────────────────────────────────────────────────────

/// Errors from S3 extent codec operations.
#[derive(snafu::Snafu)]
#[snafu(visibility(pub))]
#[snafu_virtstack::stack_trace_debug]
pub enum CodecError {
    #[snafu(display("footer too short: {size} bytes (need {S3_EXTENT_FOOTER_SIZE})"))]
    FooterTooShort {
        size: usize,
        #[snafu(implicit)]
        location: snafu::Location,
    },

    #[snafu(display("bad magic: {magic:#018x} (expected {S3_EXTENT_FOOTER_MAGIC:#018x})"))]
    BadMagic {
        magic: u64,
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

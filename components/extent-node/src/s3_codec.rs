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

use crate::extent::{ENTRY_HEADER_SIZE, Extent, decode_entry_header};

/// 8-byte footer magic identifying a v4 Lake Stream S3 extent SST file: `"LKSTSEXT"` in ASCII.
pub const S3_EXTENT_FOOTER_MAGIC: u64 = 0x4C4B_5354_5345_5854;

/// Current S3 extent file format version (v4: RocksDB-style SST footer + dual sparse indices
/// with universal 16-byte variable-stride entry framing).
pub const S3_EXTENT_VERSION: u16 = 4;

/// Fixed footer size at EOF in bytes.
pub const S3_EXTENT_FOOTER_SIZE: usize = 128;

/// Uniform RocksDB-style block trailer size: `[compression_type: u8][crc32: u32 BE]`.
pub const BLOCK_TRAILER_SIZE: usize = 5;

/// Checksum algorithm tag stored in `S3ExtentFooter::checksum_type` (`1` = CRC32 via `crc32fast`).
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
        crc32fast::hash(&buf[..116])
    }

    /// Encode this footer into a fixed 128-byte array, computing `footer_crc32`
    /// over bytes `[0..116]` automatically.
    pub fn encode(&self) -> [u8; S3_EXTENT_FOOTER_SIZE] {
        let mut buf = [0u8; S3_EXTENT_FOOTER_SIZE];
        self.encode_body(&mut buf);
        let crc32 = crc32fast::hash(&buf[..116]);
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
        let actual_crc = crc32fast::hash(&f[..116]);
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
    let crc = crc32fast::hash(&out[start_len..]);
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
    let actual_crc = crc32fast::hash(&stored[..crc_pos]);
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

// ── Encode ──────────────────────────────────────────────────────────────────

/// Lightweight O(1) zero-copy snapshot of a sealed extent's committed range.
///
/// Captured in ~50 ns under `stream.inner.read()` with zero heap allocations so
/// the lock is released immediately and all record scanning, Data Block cutting,
/// sparse index building, compression, and CRC32 work run off-thread on
/// `tokio::task::spawn_blocking`.
pub struct ExtentFlushSnapshot {
    pub stream_id: StreamId,
    pub start_offset: u64,
    pub actual_end_offset: u64,
    pub offset_span: u32,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub data: Bytes,
    /// Optional encoded `ProducerStateTable` snapshot stored in the SST v4 Meta Block.
    pub producer_state: Option<Bytes>,
}

impl ExtentFlushSnapshot {
    /// Attach an encoded `ProducerStateTable` snapshot to be written into the SST v4 Meta Block.
    pub fn with_producer_state(mut self, producer_state: Option<Bytes>) -> Self {
        self.producer_state = producer_state.filter(|b| !b.is_empty());
        self
    }
    /// Capture an O(1) zero-copy snapshot of `[extent.start_offset, min(end_offset, readable_end))`.
    pub fn from_extent(stream_id: StreamId, extent: &Extent, end_offset: u64) -> Self {
        let start_offset = extent.start_offset.0;
        let local_span = extent.readable_offset_span() as u32;
        let requested_span = if end_offset > start_offset {
            (end_offset - start_offset) as u32
        } else {
            0
        };
        let mut offset_span = std::cmp::min(requested_span, local_span);
        if offset_span < requested_span {
            log::warn!(
                "encode_extent_range: local offset_span ({local_span}) < requested ({requested_span}) \
                 for stream {stream_id} at [{start_offset}, {end_offset}), \
                 encoding span {offset_span} under partial key",
            );
        }
        let mut actual_end_offset = start_offset + offset_span as u64;

        let data: Bytes = if offset_span == 0 {
            Bytes::new()
        } else {
            let full_data = extent.committed_data();
            if offset_span < local_span {
                match extent.complete_prefix_end_for_offset(actual_end_offset) {
                    Some((complete_end, bp)) => {
                        // Floor-align `actual_end_offset` / `offset_span` to the last
                        // complete entry <= `end_offset` so snapshot metadata, `data`,
                        // and `S3ExtentFooter::end_offset` always agree identically.
                        actual_end_offset = complete_end;
                        offset_span = (complete_end - start_offset) as u32;
                        full_data.slice(0..(bp as usize).min(full_data.len()))
                    }
                    None => {
                        log::error!(
                            "s3_codec: complete_prefix_end_for_offset({}) returned None for stream={} extent={} (start={}, local_span={}); failing closed",
                            actual_end_offset,
                            stream_id,
                            extent.id,
                            start_offset,
                            local_span,
                        );
                        debug_assert!(
                            false,
                            "complete_prefix_end_for_offset must succeed for valid downward-trimmed offset"
                        );
                        actual_end_offset = start_offset;
                        offset_span = 0;
                        Bytes::new()
                    }
                }
            } else {
                full_data
            }
        };

        let (first_timestamp_ms, max_timestamp_ms) = if offset_span == 0 {
            (0, 0)
        } else {
            extent
                .timestamp_bounds_up_to(actual_end_offset)
                .unwrap_or((0, 0))
        };

        Self {
            stream_id,
            start_offset,
            actual_end_offset,
            offset_span,
            first_timestamp_ms,
            max_timestamp_ms,
            data,
            producer_state: None,
        }
    }

    fn encode_empty_footer(&self, compression: Compression, target_block_size: usize) -> Vec<u8> {
        let mut footer = S3ExtentFooter {
            stream_id: self.stream_id.0 as u64,
            start_offset: self.start_offset,
            end_offset: self.start_offset,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            file_size: S3_EXTENT_FOOTER_SIZE as u64,
            data_size: 0,
            offset_span: 0,
            entry_count: 0,
            block_count: 0,
            target_block_size: target_block_size as u32,
            offset_index_handle: BlockHandle::default(),
            time_index_handle: BlockHandle::default(),
            meta_block_handle: BlockHandle::default(),
            default_compression: compression,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };
        footer.footer_crc32 = footer.compute_crc32();
        footer.encode().to_vec()
    }

    /// Encode this snapshot into the S3 SST `.dat` format using the default
    /// `DEFAULT_S3_DATA_BLOCK_BYTES` (128 KiB) target Data Block size.
    pub fn encode(self, compression: Compression) -> Vec<u8> {
        self.encode_with_block_size(compression, DEFAULT_S3_DATA_BLOCK_BYTES)
    }

    /// Forward-only single-pass SST encoder with a configurable target Data Block size.
    pub fn encode_with_block_size(
        self,
        compression: Compression,
        target_block_size: usize,
    ) -> Vec<u8> {
        let target_block_size = target_block_size.max(ENTRY_HEADER_SIZE);

        if self.offset_span == 0 || self.data.is_empty() {
            return self.encode_empty_footer(compression, target_block_size);
        }

        let est_blocks = self.data.len().div_ceil(target_block_size).max(1);
        let est_overhead = est_blocks
            * (BLOCK_TRAILER_SIZE + OFFSET_INDEX_ENTRY_SIZE + TIME_INDEX_ENTRY_SIZE)
            + 2 * BLOCK_TRAILER_SIZE
            + S3_EXTENT_FOOTER_SIZE;
        let mut out = Vec::with_capacity(self.data.len() + est_overhead);

        let mut offset_index: Vec<OffsetIndexEntry> = Vec::with_capacity(est_blocks);
        let mut time_index: Vec<u64> = Vec::with_capacity(est_blocks);

        let data = self.data.as_ref();
        let data_len = data.len();
        let mut pos = 0usize;
        let mut rel_offset = 0u32;
        let mut entry_count = 0u32;

        let mut block_start_rel = 0u32;
        let mut block_start_pos = 0usize;
        let mut block_max_ts = 0u64;
        let mut extent_max_ts = 0u64;
        let mut first_ts_seen: Option<u64> = None;

        while rel_offset < self.offset_span && pos < data_len {
            if pos + ENTRY_HEADER_SIZE > data_len {
                log::warn!(
                    "s3_codec: snapshot data truncated at rel_offset {rel_offset}/{} header (pos={pos}, len={data_len}); finalizing prefix",
                    self.offset_span
                );
                break;
            }
            let (payload_len, rec_ts, entry_span) = decode_entry_header(&data[pos..]);
            if entry_span == 0 {
                log::warn!(
                    "s3_codec: snapshot entry at rel_offset {rel_offset} has offset_span=0; finalizing prefix"
                );
                break;
            }
            let Some(next_rel) = rel_offset.checked_add(entry_span) else {
                log::warn!("s3_codec: snapshot rel_offset overflow; finalizing prefix");
                break;
            };
            if next_rel > self.offset_span {
                break;
            }
            let Some(entry_bytes) = ENTRY_HEADER_SIZE.checked_add(payload_len) else {
                log::warn!(
                    "s3_codec: snapshot entry length overflow (payload_len={payload_len}); finalizing prefix"
                );
                break;
            };
            if pos + entry_bytes > data_len {
                log::warn!(
                    "s3_codec: snapshot data truncated at rel_offset {rel_offset}/{} payload (pos={pos}, entry_bytes={entry_bytes}, len={data_len}); finalizing prefix",
                    self.offset_span
                );
                break;
            }

            let cur_block_raw_bytes = pos - block_start_pos;
            if cur_block_raw_bytes > 0 && cur_block_raw_bytes + entry_bytes > target_block_size {
                offset_index.push(OffsetIndexEntry {
                    rel_offset: block_start_rel,
                    block_offset: out.len() as u64,
                });
                time_index.push(block_max_ts);
                encode_block_into(&mut out, &data[block_start_pos..pos], compression);

                block_start_rel = rel_offset;
                block_start_pos = pos;
                block_max_ts = 0;
            }

            if first_ts_seen.is_none() {
                first_ts_seen = Some(rec_ts);
            }
            if rec_ts > block_max_ts {
                block_max_ts = rec_ts;
            }
            if rec_ts > extent_max_ts {
                extent_max_ts = rec_ts;
            }
            pos += entry_bytes;
            rel_offset = next_rel;
            entry_count += 1;
        }

        if entry_count == 0 {
            return self.encode_empty_footer(compression, target_block_size);
        }

        // Flush final Data Block.
        offset_index.push(OffsetIndexEntry {
            rel_offset: block_start_rel,
            block_offset: out.len() as u64,
        });
        time_index.push(block_max_ts);
        encode_block_into(&mut out, &data[block_start_pos..pos], compression);

        let block_count = offset_index.len() as u32;
        let data_size = out.len() as u64;

        // Encode OffsetIndexBlock.
        let mut raw_offset_idx = Vec::with_capacity(offset_index.len() * OFFSET_INDEX_ENTRY_SIZE);
        for entry in &offset_index {
            raw_offset_idx.extend_from_slice(&entry.rel_offset.to_be_bytes());
            raw_offset_idx.extend_from_slice(&entry.block_offset.to_be_bytes());
        }
        let offset_idx_comp = if raw_offset_idx.len() >= MIN_COMPRESS_INDEX_BYTES {
            compression
        } else {
            Compression::None
        };
        let offset_index_offset = out.len() as u64;
        let offset_index_size = encode_block_into(&mut out, &raw_offset_idx, offset_idx_comp);

        // Encode TimeIndexBlock.
        let mut raw_time_idx = Vec::with_capacity(time_index.len() * TIME_INDEX_ENTRY_SIZE);
        for &ts in &time_index {
            raw_time_idx.extend_from_slice(&ts.to_be_bytes());
        }
        let time_idx_comp = if raw_time_idx.len() >= MIN_COMPRESS_INDEX_BYTES {
            compression
        } else {
            Compression::None
        };
        let time_index_offset = out.len() as u64;
        let time_index_size = encode_block_into(&mut out, &raw_time_idx, time_idx_comp);

        // Optional Meta Block: encoded `ProducerStateTable` snapshot at extent end.
        let meta_block_handle = if let Some(ref ps) = self.producer_state
            && !ps.is_empty()
        {
            let meta_comp = if ps.len() >= MIN_COMPRESS_INDEX_BYTES {
                compression
            } else {
                Compression::None
            };
            let meta_offset = out.len() as u64;
            let meta_size = encode_block_into(&mut out, ps, meta_comp);
            BlockHandle::new(meta_offset, meta_size)
        } else {
            BlockHandle::default()
        };

        let file_size = (out.len() + S3_EXTENT_FOOTER_SIZE) as u64;
        let actual_offset_span = rel_offset;
        let actual_end_offset = self.start_offset + actual_offset_span as u64;
        let first_timestamp_ms = first_ts_seen.unwrap_or(0);
        let max_timestamp_ms = extent_max_ts;

        let mut footer = S3ExtentFooter {
            stream_id: self.stream_id.0 as u64,
            start_offset: self.start_offset,
            end_offset: actual_end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            file_size,
            data_size,
            offset_span: actual_offset_span,
            entry_count,
            block_count,
            target_block_size: target_block_size as u32,
            offset_index_handle: BlockHandle::new(offset_index_offset, offset_index_size),
            time_index_handle: BlockHandle::new(time_index_offset, time_index_size),
            meta_block_handle,
            default_compression: compression,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };
        footer.footer_crc32 = footer.compute_crc32();
        out.extend_from_slice(&footer.encode());
        out
    }
}

/// Encode a sealed extent into the S3 SST file format with byte-targeted
/// Data Blocks (`DEFAULT_S3_DATA_BLOCK_BYTES`) and dual sparse indices.
pub fn encode_extent(stream_id: StreamId, extent: &Extent, compression: Compression) -> Vec<u8> {
    let end_offset = extent.readable_end_offset().0;
    ExtentFlushSnapshot::from_extent(stream_id, extent, end_offset).encode(compression)
}

/// Encode a sealed extent for S3 upload, respecting an authoritative `end_offset`.
///
/// During DR flush, a secondary may hold more or fewer records than the
/// quorum-committed point:
/// - **More data**: encodes only `[start_offset, end_offset)`, trimming excess.
/// - **Less data**: encodes all local data `[start_offset, local_end)` under a
///   different S3 key so it doesn't overwrite the canonical object.
///
/// Returns `(encoded_bytes, actual_end_offset)`.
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

/// Decode and validate the Kafka-style sparse offset index (`OffsetIndexBlock`).
pub fn decode_offset_index(
    footer: &S3ExtentFooter,
    stored_block: &[u8],
) -> Result<Vec<OffsetIndexEntry>, CodecError> {
    if footer.block_count == 0 {
        return Ok(Vec::new());
    }
    let expected_raw_len = (footer.block_count as usize)
        .checked_mul(OFFSET_INDEX_ENTRY_SIZE)
        .ok_or_else(|| {
            CorruptDataSnafu {
                message: "offset index length overflow".to_string(),
            }
            .build()
        })?;
    let raw = decode_block(stored_block, expected_raw_len)?;
    if raw.len() != expected_raw_len {
        return Err(CorruptDataSnafu {
            message: format!(
                "offset index raw size mismatch: got {}, expected {}",
                raw.len(),
                expected_raw_len
            ),
        }
        .build());
    }

    let mut entries = Vec::with_capacity(footer.block_count as usize);
    for i in 0..footer.block_count as usize {
        let pos = i * OFFSET_INDEX_ENTRY_SIZE;
        let rel_offset = u32::from_be_bytes(raw[pos..pos + 4].try_into().unwrap());
        let block_offset = u64::from_be_bytes(raw[pos + 4..pos + 12].try_into().unwrap());
        if i == 0 {
            if rel_offset != 0 || block_offset != 0 {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "first offset index entry must start at (0, 0), got ({rel_offset}, {block_offset})"
                    ),
                }
                .build());
            }
        } else {
            let prev: OffsetIndexEntry = entries[i - 1];
            if rel_offset <= prev.rel_offset || rel_offset >= footer.offset_span {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "offset index rel_offset out of order at block {i}: {rel_offset} (prev={}, offset_span={})",
                        prev.rel_offset, footer.offset_span
                    ),
                }
                .build());
            }
            if block_offset < prev.block_offset + BLOCK_TRAILER_SIZE as u64
                || block_offset >= footer.data_size
            {
                return Err(CorruptDataSnafu {
                    message: format!(
                        "offset index block_offset invalid at block {i}: {block_offset} (prev={}, data_size={})",
                        prev.block_offset, footer.data_size
                    ),
                }
                .build());
            }
        }
        entries.push(OffsetIndexEntry {
            rel_offset,
            block_offset,
        });
    }
    if let Some(last) = entries.last()
        && footer.data_size < last.block_offset + BLOCK_TRAILER_SIZE as u64
    {
        return Err(CorruptDataSnafu {
            message: format!(
                "final data block too small: block_offset={}, data_size={}",
                last.block_offset, footer.data_size
            ),
        }
        .build());
    }
    Ok(entries)
}

/// Decode and validate the sparse max-timestamp index (`TimeIndexBlock`).
pub fn decode_time_index(
    footer: &S3ExtentFooter,
    stored_block: &[u8],
) -> Result<Vec<u64>, CodecError> {
    if footer.block_count == 0 {
        return Ok(Vec::new());
    }
    let expected_raw_len = (footer.block_count as usize)
        .checked_mul(TIME_INDEX_ENTRY_SIZE)
        .ok_or_else(|| {
            CorruptDataSnafu {
                message: "time index length overflow".to_string(),
            }
            .build()
        })?;
    let raw = decode_block(stored_block, expected_raw_len)?;
    if raw.len() != expected_raw_len {
        return Err(CorruptDataSnafu {
            message: format!(
                "time index raw size mismatch: got {}, expected {}",
                raw.len(),
                expected_raw_len
            ),
        }
        .build());
    }

    let mut timestamps = Vec::with_capacity(footer.block_count as usize);
    for i in 0..footer.block_count as usize {
        let pos = i * TIME_INDEX_ENTRY_SIZE;
        let ts = u64::from_be_bytes(raw[pos..pos + 8].try_into().unwrap());
        if ts > footer.max_timestamp_ms {
            return Err(CorruptDataSnafu {
                message: format!(
                    "time index block {i} max {ts} exceeds footer max_timestamp_ms {}",
                    footer.max_timestamp_ms
                ),
            }
            .build());
        }
        timestamps.push(ts);
    }
    Ok(timestamps)
}

/// Decode and validate the optional SST v4 Meta Block (`meta_block_handle`) carrying a
/// `ProducerStateTable` snapshot truncated at `footer.end_offset` (`IDP-005`).
///
/// Returns `Ok(None)` when the extent has no meta block (`meta_block_handle.size == 0`),
/// and `Err(CodecError::CorruptData)` if the block trailer or `ProducerStateTable` CRC fails.
pub fn decode_producer_state_meta_block(
    footer: &S3ExtentFooter,
    stored_meta_block: &[u8],
) -> Result<Option<crate::producer_state::ProducerStateTable>, CodecError> {
    if footer.meta_block_handle.size == 0 {
        return Ok(None);
    }
    let raw = decode_block(stored_meta_block, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES)?;
    let mut table = crate::producer_state::ProducerStateTable::decode_snapshot(&raw)
        .map_err(|message| CorruptDataSnafu { message }.build())?;
    table.truncate_from_offset(footer.end_offset);
    Ok(Some(table))
}

/// Compute the byte range `(start, end_exclusive)` within the S3 object for Data Block `block_idx`.
pub fn data_block_byte_range(
    footer: &S3ExtentFooter,
    offset_index: &[OffsetIndexEntry],
    block_idx: u32,
) -> Result<(u64, u64), CodecError> {
    let idx = block_idx as usize;
    if idx >= offset_index.len() {
        return Err(CorruptDataSnafu {
            message: format!(
                "data block index {block_idx} out of bounds (block_count={})",
                offset_index.len()
            ),
        }
        .build());
    }
    let start = offset_index[idx].block_offset;
    let end = if idx + 1 < offset_index.len() {
        offset_index[idx + 1].block_offset
    } else {
        footer.data_size
    };
    if end < start + BLOCK_TRAILER_SIZE as u64 || end > footer.data_size {
        return Err(CorruptDataSnafu {
            message: format!("invalid data block {block_idx} byte range: {start}..{end}"),
        }
        .build());
    }
    Ok((start, end))
}

/// Compute the expected logical `(start_rel_offset, offset_span)` covered by Data Block `block_idx`.
pub fn data_block_offset_span(
    footer: &S3ExtentFooter,
    offset_index: &[OffsetIndexEntry],
    block_idx: u32,
) -> Result<(u32, u32), CodecError> {
    let idx = block_idx as usize;
    if idx >= offset_index.len() {
        return Err(CorruptDataSnafu {
            message: format!(
                "data block index {block_idx} out of bounds (block_count={})",
                offset_index.len()
            ),
        }
        .build());
    }
    let start_rel = offset_index[idx].rel_offset;
    let end_rel = if idx + 1 < offset_index.len() {
        offset_index[idx + 1].rel_offset
    } else {
        footer.offset_span
    };
    if end_rel <= start_rel {
        return Err(CorruptDataSnafu {
            message: format!("invalid data block {block_idx} offset range: {start_rel}..{end_rel}"),
        }
        .build());
    }
    Ok((start_rel, end_rel - start_rel))
}

/// Verify the 5-byte block trailer CRC32, decompress a Data Block, and parse its
/// universal 16-byte-header entries (`[len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]`)
/// using zero-copy `Bytes::slice` over the single decompressed block buffer.
pub fn decode_data_block_records(
    stored_block: &[u8],
    max_decompressed_size: usize,
    block_start_rel_offset: u32,
) -> Result<Vec<CachedRecord>, CodecError> {
    let raw = Bytes::from(decode_block(stored_block, max_decompressed_size)?);
    let mut records = Vec::new();
    let mut pos = 0usize;
    let mut cur_rel = block_start_rel_offset;
    while pos < raw.len() {
        if pos + ENTRY_HEADER_SIZE > raw.len() {
            return Err(CorruptDataSnafu {
                message: format!("truncated entry header at byte {pos} of {}", raw.len()),
            }
            .build());
        }
        let (len, timestamp_ms, offset_span) = decode_entry_header(&raw[pos..]);
        if offset_span == 0 {
            return Err(CorruptDataSnafu {
                message: format!("invalid offset_span=0 in data block at byte {pos}"),
            }
            .build());
        }
        let next_rel = cur_rel.checked_add(offset_span).ok_or_else(|| {
            CorruptDataSnafu {
                message: format!("entry rel_offset overflow in data block at byte {pos}"),
            }
            .build()
        })?;
        pos += ENTRY_HEADER_SIZE;
        if pos + len > raw.len() {
            return Err(CorruptDataSnafu {
                message: format!(
                    "truncated entry payload at byte {pos}: need {len}, have {}",
                    raw.len() - pos
                ),
            }
            .build());
        }
        records.push(CachedRecord {
            rel_offset: cur_rel,
            offset_span,
            timestamp_ms,
            payload: raw.slice(pos..pos + len),
        });
        pos += len;
        cur_rel = next_rel;
    }
    Ok(records)
}

/// Like [`decode_data_block_records`], additionally asserting that the total
/// logical offset span of decoded entries matches `expected_offset_span`
/// (derived from `OffsetIndexBlock`).
pub fn decode_data_block_records_exact(
    stored_block: &[u8],
    max_decompressed_size: usize,
    block_start_rel_offset: u32,
    expected_offset_span: u32,
) -> Result<Vec<CachedRecord>, CodecError> {
    let records =
        decode_data_block_records(stored_block, max_decompressed_size, block_start_rel_offset)?;
    let actual_span: u32 = records
        .iter()
        .try_fold(0u32, |acc, r| acc.checked_add(r.offset_span))
        .ok_or_else(|| {
            CorruptDataSnafu {
                message: "data block total offset_span overflow".to_string(),
            }
            .build()
        })?;
    if actual_span != expected_offset_span {
        return Err(CorruptDataSnafu {
            message: format!(
                "data block offset_span mismatch: decoded {actual_span}, offset index expects {expected_offset_span}"
            ),
        }
        .build());
    }
    Ok(records)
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

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{Epoch, ExtentId, Offset};

    fn sealed_extent(payloads: &[&[u8]]) -> Extent {
        let extent = Extent::with_capacity(ExtentId(1), Offset(0), 2 * 1024 * 1024, Epoch(0));
        for payload in payloads {
            extent
                .append(Bytes::copy_from_slice(payload))
                .expect("append should succeed");
        }
        extent.seal(None);
        extent
    }

    fn sealed_extent_at(start_offset: u64, payloads: &[&[u8]]) -> Extent {
        let extent =
            Extent::with_capacity(ExtentId(1), Offset(start_offset), 2 * 1024 * 1024, Epoch(0));
        for payload in payloads {
            extent
                .append(Bytes::copy_from_slice(payload))
                .expect("append should succeed");
        }
        extent.seal(None);
        extent
    }

    fn decode_all_blocks(
        encoded: &[u8],
    ) -> (
        S3ExtentFooter,
        Vec<OffsetIndexEntry>,
        Vec<u64>,
        Vec<CachedRecord>,
    ) {
        let footer = S3ExtentFooter::decode(encoded).expect("decode footer");
        assert_eq!(footer.file_size as usize, encoded.len());
        if footer.block_count == 0 {
            return (footer, Vec::new(), Vec::new(), Vec::new());
        }
        let off_start = footer.offset_index_handle.offset as usize;
        let off_end = footer.offset_index_handle.end_offset().unwrap() as usize;
        let offset_index = decode_offset_index(&footer, &encoded[off_start..off_end]).unwrap();

        let ts_start = footer.time_index_handle.offset as usize;
        let ts_end = footer.time_index_handle.end_offset().unwrap() as usize;
        let time_index = decode_time_index(&footer, &encoded[ts_start..ts_end]).unwrap();

        let mut all_records = Vec::new();
        for b in 0..footer.block_count {
            let (bs, be) = data_block_byte_range(&footer, &offset_index, b).unwrap();
            let recs = decode_data_block_records(
                &encoded[bs as usize..be as usize],
                DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
                offset_index[b as usize].rel_offset,
            )
            .unwrap();
            all_records.extend(recs);
        }
        (footer, offset_index, time_index, all_records)
    }

    // ── Footer tests ────────────────────────────────────────────────────────

    #[test]
    fn footer_encode_decode_round_trip() {
        let mut footer = S3ExtentFooter {
            stream_id: 42,
            start_offset: 1000,
            end_offset: 2000,
            first_timestamp_ms: 1_764_580_000_000,
            max_timestamp_ms: 1_764_580_060_000,
            file_size: 50000 + 200 + 133 + S3_EXTENT_FOOTER_SIZE as u64,
            data_size: 50000,
            offset_span: 1000,
            entry_count: 100,
            block_count: 16,
            target_block_size: DEFAULT_S3_DATA_BLOCK_BYTES as u32,
            offset_index_handle: BlockHandle::new(50000, 200),
            time_index_handle: BlockHandle::new(50200, 133),
            meta_block_handle: BlockHandle::default(),
            default_compression: Compression::Zstd,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };
        footer.footer_crc32 = footer.compute_crc32();

        let encoded = footer.encode();
        assert_eq!(encoded.len(), S3_EXTENT_FOOTER_SIZE);

        let decoded = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer, decoded);
    }

    #[test]
    fn footer_rejects_bad_magic_version_crc_and_short_buf() {
        let extent = sealed_extent(&[b"abc"]);
        let encoded = encode_extent(StreamId(1), &extent, Compression::None);

        // Short buffer
        assert!(matches!(
            S3ExtentFooter::decode(&encoded[..64]),
            Err(CodecError::FooterTooShort { .. })
        ));

        // Bad magic
        let mut bad_magic = encoded.clone();
        let last = bad_magic.len() - 1;
        bad_magic[last] ^= 0xFF;
        assert!(matches!(
            S3ExtentFooter::decode(&bad_magic),
            Err(CodecError::BadMagic { .. })
        ));

        // Bad version (bytes 114..116 of footer)
        let mut bad_ver = encoded.clone();
        let f_base = bad_ver.len() - S3_EXTENT_FOOTER_SIZE;
        bad_ver[f_base + 114..f_base + 116].copy_from_slice(&3u16.to_be_bytes());
        assert!(matches!(
            S3ExtentFooter::decode(&bad_ver),
            Err(CodecError::UnsupportedVersion { version: 3, .. })
        ));

        // Corrupted footer body byte -> CRC32 mismatch
        let mut bad_crc = encoded.clone();
        bad_crc[f_base] ^= 0x01;
        let err = S3ExtentFooter::decode(&bad_crc).unwrap_err();
        assert!(err.to_string().contains("footer CRC32 mismatch"), "{err}");
    }

    #[test]
    fn s3_key_format() {
        let key = s3_key("default", StreamId(42), 1000, 2000);
        assert_eq!(key, "default/data/42/1000_2000.dat");
    }

    // ── Encode / Decode tests ───────────────────────────────────────────────

    #[test]
    fn encode_empty_extent_is_exact_128b_footer() {
        let extent = sealed_extent(&[]);
        let encoded = encode_extent(StreamId(1), &extent, Compression::None);

        assert_eq!(encoded.len(), S3_EXTENT_FOOTER_SIZE);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer.offset_span, 0);
        assert_eq!(footer.entry_count, 0);
        assert_eq!(footer.block_count, 0);
        assert_eq!(footer.data_size, 0);
        assert_eq!(footer.file_size, S3_EXTENT_FOOTER_SIZE as u64);
        assert_eq!(footer.start_offset, 0);
        assert_eq!(footer.end_offset, 0);
    }

    #[test]
    fn encode_small_extent_single_block() {
        let extent = sealed_extent(&[b"aaa", b"bbb", b"ccc"]);
        let encoded = encode_extent(StreamId(5), &extent, Compression::None);

        let (footer, offset_idx, time_idx, recs) = decode_all_blocks(&encoded);
        assert_eq!(footer.stream_id, 5);
        assert_eq!(footer.offset_span, 3);
        assert_eq!(footer.entry_count, 3);
        assert_eq!(footer.block_count, 1);
        assert_eq!(footer.start_offset, 0);
        assert_eq!(footer.end_offset, 3);
        // 3 * (16 + 3) = 57 bytes raw + 5 byte block trailer = 62 bytes data section
        assert_eq!(footer.data_size, 62);
        assert_eq!(
            offset_idx,
            vec![OffsetIndexEntry {
                rel_offset: 0,
                block_offset: 0
            }]
        );
        assert_eq!(time_idx.len(), 1);
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0].payload.as_ref(), b"aaa");
        assert_eq!(recs[2].payload.as_ref(), b"ccc");
    }

    #[test]
    fn encode_multi_block_all_compressions_and_sparse_indices() {
        // 300 records x ~60B each (~18 KiB) with 4 KiB target block size -> 5 blocks.
        let ext = Extent::with_capacity(ExtentId(1), Offset(100), 1024 * 1024, Epoch(0));
        for i in 0..300u64 {
            let payload = format!("record-{i:04}-compressible-payload-data-for-sst-block");
            ext.append_entry(Bytes::from(payload), 1, 10_000 + i * 10)
                .unwrap();
        }
        ext.seal(None);

        let raw_encoded = ExtentFlushSnapshot::from_extent(StreamId(10), &ext, 400)
            .encode_with_block_size(Compression::None, 4096);
        let raw_footer = S3ExtentFooter::decode(&raw_encoded).unwrap();
        assert!(
            raw_footer.block_count >= 4,
            "expected >=4 blocks, got {}",
            raw_footer.block_count
        );

        for comp in [Compression::None, Compression::Zstd, Compression::Lz4] {
            let encoded = ExtentFlushSnapshot::from_extent(StreamId(10), &ext, 400)
                .encode_with_block_size(comp, 4096);
            let (footer, offset_idx, time_idx, recs) = decode_all_blocks(&encoded);

            assert_eq!(footer.version, S3_EXTENT_VERSION);
            assert_eq!(footer.start_offset, 100);
            assert_eq!(footer.end_offset, 400);
            assert_eq!(footer.offset_span, 300);
            assert_eq!(footer.entry_count, 300);
            assert_eq!(footer.first_timestamp_ms, 10_000);
            assert_eq!(footer.max_timestamp_ms, 10_000 + 299 * 10);
            assert_eq!(footer.default_compression, comp);
            assert_eq!(offset_idx.len(), footer.block_count as usize);
            assert_eq!(time_idx.len(), footer.block_count as usize);
            assert_eq!(recs.len(), 300);

            if comp != Compression::None {
                assert!(
                    footer.data_size < raw_footer.data_size,
                    "{comp:?} should shrink data_size: {} vs {}",
                    footer.data_size,
                    raw_footer.data_size
                );
            }

            for b in 0..footer.block_count as usize {
                let seq_start = offset_idx[b].rel_offset as usize;
                let seq_end = if b + 1 < offset_idx.len() {
                    offset_idx[b + 1].rel_offset as usize
                } else {
                    footer.offset_span as usize
                };
                assert_eq!(time_idx[b], 10_000 + (seq_end - 1) as u64 * 10);
                assert_eq!(recs[seq_start].timestamp_ms, 10_000 + seq_start as u64 * 10);
            }
        }
    }

    #[test]
    fn incompressible_block_auto_bypasses_to_none_trailer() {
        // Pseudo-random incompressible bytes (LCG).
        let mut state = 0x1234_5678_9ABC_DEF0u64;
        let mut noise = vec![0u8; 4096];
        for b in &mut noise {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            *b = (state >> 56) as u8;
        }

        let extent = sealed_extent(&[&noise]);
        for comp in [Compression::Zstd, Compression::Lz4] {
            let encoded = encode_extent(StreamId(7), &extent, comp);
            let footer = S3ExtentFooter::decode(&encoded).unwrap();
            let offset_idx = decode_offset_index(
                &footer,
                &encoded[footer.offset_index_handle.offset as usize
                    ..footer.offset_index_handle.end_offset().unwrap() as usize],
            )
            .unwrap();
            let (bs, be) = data_block_byte_range(&footer, &offset_idx, 0).unwrap();
            let stored = &encoded[bs as usize..be as usize];
            let trailer_comp = stored[stored.len() - BLOCK_TRAILER_SIZE];
            assert_eq!(
                trailer_comp,
                Compression::None as u8,
                "incompressible block under {comp:?} must store Compression::None in trailer"
            );
            let recs =
                decode_data_block_records(stored, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, 0).unwrap();
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].payload.as_ref(), noise.as_slice());
        }
    }

    #[test]
    fn oversized_single_record_forms_dedicated_block() {
        // A 512 KiB record exceeds DEFAULT_S3_DATA_BLOCK_BYTES (128 KiB) -> dedicated 1-record block.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 2 * 1024 * 1024, Epoch(0));
        ext.append(Bytes::from_static(b"small-before")).unwrap();
        ext.append(Bytes::from(vec![0xABu8; 512 * 1024])).unwrap();
        ext.append(Bytes::from_static(b"small-after")).unwrap();
        ext.seal(None);

        let encoded = encode_extent(StreamId(9), &ext, Compression::Lz4);
        let (footer, offset_idx, _, recs) = decode_all_blocks(&encoded);
        assert_eq!(footer.block_count, 3);
        assert_eq!(offset_idx[0].rel_offset, 0);
        assert_eq!(offset_idx[1].rel_offset, 1);
        assert_eq!(offset_idx[2].rel_offset, 2);
        assert_eq!(recs.len(), 3);
        assert_eq!(recs[0].payload.as_ref(), b"small-before");
        assert_eq!(recs[1].payload.len(), 512 * 1024);
        assert_eq!(recs[2].payload.as_ref(), b"small-after");
    }

    #[test]
    fn encode_extent_range_trim_and_partial() {
        let extent = sealed_extent_at(100, &[b"a", b"b", b"c", b"d", b"e"]);

        // Trim excess local records
        let (enc_trim, actual_trim) =
            encode_extent_range(StreamId(1), &extent, Compression::None, 103);
        assert_eq!(actual_trim, 103);
        let (f_trim, _, _, recs_trim) = decode_all_blocks(&enc_trim);
        assert_eq!(f_trim.offset_span, 3);
        assert_eq!(f_trim.entry_count, 3);
        assert_eq!(f_trim.end_offset, 103);
        assert_eq!(recs_trim.len(), 3);

        // Partial local records (< requested end_offset)
        let (enc_part, actual_part) =
            encode_extent_range(StreamId(1), &extent, Compression::None, 110);
        assert_eq!(actual_part, 105);
        let (f_part, _, _, recs_part) = decode_all_blocks(&enc_part);
        assert_eq!(f_part.offset_span, 5);
        assert_eq!(f_part.end_offset, 105);
        assert_eq!(recs_part.len(), 5);

        // Zero requested records
        let (enc_empty, actual_empty) =
            encode_extent_range(StreamId(1), &extent, Compression::None, 100);
        assert_eq!(actual_empty, 100);
        let f_empty = S3ExtentFooter::decode(&enc_empty).unwrap();
        assert_eq!(f_empty.offset_span, 0);
        assert_eq!(enc_empty.len(), S3_EXTENT_FOOTER_SIZE);
    }

    #[test]
    fn recycled_extent_stale_index_does_not_truncate_or_panic_s3_flush() {
        let mut ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        for i in 0..20u32 {
            ext.append(Bytes::from(format!("g1-{i:07}"))).unwrap();
        }
        ext.seal(None);

        ext.reset(ExtentId(2), Offset(20), Epoch(0));
        for i in 0..5u32 {
            ext.append(Bytes::from(vec![b'A' + i as u8; 200])).unwrap();
        }
        ext.seal(None);
        let snap2 = ExtentFlushSnapshot::from_extent(StreamId(1), &ext, 25);
        assert_eq!(snap2.offset_span, 5);
        let enc2 = snap2.encode(Compression::None);
        let (_, _, _, recs2) = decode_all_blocks(&enc2);
        assert_eq!(recs2.len(), 5);
        for (i, rec) in recs2.iter().enumerate() {
            assert_eq!(rec.payload.as_ref(), vec![b'A' + i as u8; 200].as_slice());
        }

        ext.reset(ExtentId(3), Offset(25), Epoch(0));
        for i in 0..3u32 {
            ext.append(Bytes::from(format!("t{i:03}"))).unwrap();
        }
        ext.seal(None);
        let snap3 = ExtentFlushSnapshot::from_extent(StreamId(1), &ext, 28);
        let enc3 = snap3.encode(Compression::Lz4);
        let (_, _, _, recs3) = decode_all_blocks(&enc3);
        assert_eq!(recs3.len(), 3);
        assert_eq!(recs3[0].payload.as_ref(), b"t000");
        assert_eq!(recs3[2].payload.as_ref(), b"t002");
    }

    #[test]
    fn compression_config_and_tag_round_trip() {
        assert_eq!(Compression::from_config("none").unwrap(), Compression::None);
        assert_eq!(Compression::from_config("").unwrap(), Compression::None);
        assert_eq!(Compression::from_config("zstd").unwrap(), Compression::Zstd);
        assert_eq!(Compression::from_config("ZSTD").unwrap(), Compression::Zstd);
        assert_eq!(Compression::from_config("lz4").unwrap(), Compression::Lz4);
        assert_eq!(Compression::from_config("LZ4").unwrap(), Compression::Lz4);
        assert!(Compression::from_config("brotli").is_err());

        for val in 0..=2u8 {
            assert_eq!(Compression::from_u8(val).unwrap() as u8, val);
        }
        assert!(Compression::from_u8(3).is_err());
    }

    // ── T-1: Footer layout validation ───────────────────────────────────────

    #[test]
    fn footer_validate_layout_rejects_invalid_and_overlapping_sections() {
        let base_valid = || S3ExtentFooter {
            stream_id: 1,
            start_offset: 100,
            end_offset: 200,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 2000,
            file_size: 1000 + 50 + 40 + S3_EXTENT_FOOTER_SIZE as u64,
            data_size: 1000,
            offset_span: 100,
            entry_count: 100,
            block_count: 4,
            target_block_size: DEFAULT_S3_DATA_BLOCK_BYTES as u32,
            offset_index_handle: BlockHandle::new(1000, 50),
            time_index_handle: BlockHandle::new(1050, 40),
            meta_block_handle: BlockHandle::default(),
            default_compression: Compression::None,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };
        assert!(S3ExtentFooter::decode(&base_valid().encode()).is_ok());

        // 1. start + record_count != end_offset
        let mut f = base_valid();
        f.end_offset = 201;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 2. Inverted min/max timestamps
        let mut f = base_valid();
        f.first_timestamp_ms = 3000;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 3. Empty extent with meta_block_handle != default (ISSUE-6)
        let mut f = S3ExtentFooter {
            stream_id: 1,
            start_offset: 0,
            end_offset: 0,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            file_size: 10 + S3_EXTENT_FOOTER_SIZE as u64,
            data_size: 0,
            offset_span: 0,
            entry_count: 0,
            block_count: 0,
            target_block_size: DEFAULT_S3_DATA_BLOCK_BYTES as u32,
            offset_index_handle: BlockHandle::default(),
            time_index_handle: BlockHandle::default(),
            meta_block_handle: BlockHandle::new(0, 10),
            default_compression: Compression::None,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));
        // Empty extent with non-zero data_size
        f.meta_block_handle = BlockHandle::default();
        f.data_size = 10;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 4. Non-empty with block_count == 0 or block_count > record_count
        let mut f = base_valid();
        f.block_count = 0;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));
        let mut f = base_valid();
        f.block_count = 101;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 5. Overlapping offset_index and time_index handles
        let mut f = base_valid();
        f.time_index_handle = BlockHandle::new(1040, 50);
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 6. Gap between data_size and offset_index_handle
        let mut f = base_valid();
        f.offset_index_handle = BlockHandle::new(1010, 50);
        f.time_index_handle = BlockHandle::new(1060, 40);
        f.file_size = 1100 + S3_EXTENT_FOOTER_SIZE as u64;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 7. file_size mismatch
        let mut f = base_valid();
        f.file_size += 1;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));

        // 8. Unsupported checksum_type
        let mut f = base_valid();
        f.checksum_type = 99;
        assert!(matches!(
            S3ExtentFooter::decode(&f.encode()),
            Err(CodecError::CorruptData { .. })
        ));
    }

    // ── T-2: Corrupt offset/time index rejection ────────────────────────────

    #[test]
    fn decode_offset_and_time_indices_reject_corrupt_entries() {
        let footer = S3ExtentFooter {
            stream_id: 1,
            start_offset: 0,
            end_offset: 20,
            first_timestamp_ms: 100,
            max_timestamp_ms: 500,
            file_size: 200 + 29 + 21 + S3_EXTENT_FOOTER_SIZE as u64,
            data_size: 200,
            offset_span: 20,
            entry_count: 20,
            block_count: 2,
            target_block_size: 100,
            offset_index_handle: BlockHandle::new(200, 29),
            time_index_handle: BlockHandle::new(229, 21),
            meta_block_handle: BlockHandle::default(),
            default_compression: Compression::None,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };

        let wrap = |raw: &[u8]| {
            let mut out = Vec::new();
            encode_block_into(&mut out, raw, Compression::None);
            out
        };

        let encode_off = |entries: &[(u32, u64)]| {
            let mut raw = Vec::new();
            for &(r, b) in entries {
                raw.extend_from_slice(&r.to_be_bytes());
                raw.extend_from_slice(&b.to_be_bytes());
            }
            wrap(&raw)
        };
        let encode_ts = |entries: &[u64]| {
            let mut raw = Vec::new();
            for &t in entries {
                raw.extend_from_slice(&t.to_be_bytes());
            }
            wrap(&raw)
        };

        // Valid baseline
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (10, 100)])).is_ok());
        assert!(decode_time_index(&footer, &encode_ts(&[200, 500])).is_ok());

        // Non-zero first entry
        assert!(decode_offset_index(&footer, &encode_off(&[(1, 0), (10, 100)])).is_err());
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 5), (10, 100)])).is_err());
        // Non-monotonic rel_offset / rel_offset >= record_count
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (0, 100)])).is_err());
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (20, 100)])).is_err());
        // block_offset too close (< BLOCK_TRAILER_SIZE) or >= data_size
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (10, 4)])).is_err());
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 0), (10, 200)])).is_err());
        // Raw size mismatch (only 1 entry when block_count == 2)
        assert!(decode_offset_index(&footer, &encode_off(&[(0, 0)])).is_err());

        // Time index: out-of-order per-block maxes are valid (CreateTime),
        // while any entry exceeding footer.max_timestamp_ms or raw size mismatch is rejected.
        assert!(decode_time_index(&footer, &encode_ts(&[300, 200])).is_ok());
        assert!(decode_time_index(&footer, &encode_ts(&[501, 200])).is_err());
        assert!(decode_time_index(&footer, &encode_ts(&[300, 501])).is_err());
        assert!(decode_time_index(&footer, &encode_ts(&[300])).is_err());
    }

    // ── T-3: Compressed sparse index blocks (Zstd & Lz4) ────────────────────

    #[test]
    fn compressed_index_blocks_round_trip_zstd_and_lz4() {
        // 40 blocks -> OffsetIndex = 480 B >= 256 B, TimeIndex = 320 B >= 256 B.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 2 * 1024 * 1024, Epoch(0));
        for i in 0..400u64 {
            ext.append_entry(
                Bytes::from(format!("compressed-idx-rec-{i:04}-payload-padding")),
                1,
                1_764_580_000_000 + i,
            )
            .unwrap();
        }
        ext.seal(None);

        for comp in [Compression::Zstd, Compression::Lz4] {
            let encoded = ExtentFlushSnapshot::from_extent(StreamId(33), &ext, 400)
                .encode_with_block_size(comp, 512);
            let (footer, offset_idx, time_idx, recs) = decode_all_blocks(&encoded);
            assert!(
                footer.block_count >= 35,
                "expected >=35 blocks to trigger index compression, got {}",
                footer.block_count
            );
            // Verify both sparse index blocks actually compressed under Zstd/Lz4.
            let off_end = footer.offset_index_handle.end_offset().unwrap() as usize;
            let off_trailer_comp = encoded[off_end - BLOCK_TRAILER_SIZE];
            let ts_end = footer.time_index_handle.end_offset().unwrap() as usize;
            let ts_trailer_comp = encoded[ts_end - BLOCK_TRAILER_SIZE];
            assert_eq!(
                off_trailer_comp, comp as u8,
                "OffsetIndexBlock should be compressed with {comp:?}"
            );
            assert_eq!(
                ts_trailer_comp, comp as u8,
                "TimeIndexBlock should be compressed with {comp:?}"
            );
            assert_eq!(offset_idx.len(), footer.block_count as usize);
            assert_eq!(time_idx.len(), footer.block_count as usize);
            assert_eq!(recs.len(), 400);
        }
    }

    // ── T-13: 256 MiB worst-case tiny-record sparse index fits in 64 KiB ────

    #[test]
    fn worst_case_256mib_tiny_records_index_fits_in_64kib_suffix() {
        // 256 MiB / 128 KiB = 2,048 Data Blocks (worst case for 20 B MQTT payloads).
        let block_count = (256 * 1024 * 1024) / DEFAULT_S3_DATA_BLOCK_BYTES;
        assert_eq!(block_count, 2048);

        let mut raw_offset = Vec::with_capacity(block_count * OFFSET_INDEX_ENTRY_SIZE);
        let mut raw_time = Vec::with_capacity(block_count * TIME_INDEX_ENTRY_SIZE);
        for b in 0..block_count {
            let rel_off = (b * 4096) as u32;
            let byte_off = (b * DEFAULT_S3_DATA_BLOCK_BYTES) as u64;
            let max_ts = 1_764_580_000_000u64 + (b as u64) * 5;
            raw_offset.extend_from_slice(&rel_off.to_be_bytes());
            raw_offset.extend_from_slice(&byte_off.to_be_bytes());
            raw_time.extend_from_slice(&max_ts.to_be_bytes());
        }

        for comp in [Compression::None, Compression::Lz4, Compression::Zstd] {
            let mut tail = Vec::new();
            let off_sz = encode_block_into(&mut tail, &raw_offset, comp) as usize;
            let ts_sz = encode_block_into(&mut tail, &raw_time, comp) as usize;
            let total_meta_bytes = off_sz + ts_sz + S3_EXTENT_FOOTER_SIZE;
            assert!(
                total_meta_bytes <= 64 * 1024,
                "256 MiB worst-case footer+indices under {comp:?} ({total_meta_bytes} B) must fit in 64 KiB suffix"
            );
        }
    }

    // ── T-15 (ISSUE-3): Seal limit < committed_count & truncated snapshot ───

    #[test]
    fn encode_with_seal_limit_below_committed_count_does_not_panic() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(50), 64 * 1024, Epoch(0));
        for i in 0..10u64 {
            ext.append_entry(Bytes::from(format!("rec-{i}")), 1, 1_000 + i * 10)
                .unwrap();
        }
        ext.seal(None);
        ext.correct_seal_offset(54);
        assert_eq!(ext.offset_span(), 10);
        assert_eq!(ext.readable_offset_span(), 4);

        let (encoded, actual_end) = encode_extent_range(StreamId(7), &ext, Compression::Zstd, 60);
        assert_eq!(actual_end, 54);
        let (footer, _, _, recs) = decode_all_blocks(&encoded);
        assert_eq!(footer.offset_span, 4);
        assert_eq!(footer.entry_count, 4);
        assert_eq!(footer.end_offset, 54);
        assert_eq!(recs.len(), 4);
        assert_eq!(recs[3].payload.as_ref(), b"rec-3");

        let mut snap = ExtentFlushSnapshot::from_extent(StreamId(7), &ext, 54);
        snap.offset_span = 99;
        let defensive = snap.encode(Compression::Lz4);
        let (f_def, _, _, recs_def) = decode_all_blocks(&defensive);
        assert_eq!(f_def.offset_span, 4);
        assert_eq!(f_def.end_offset, 54);
        assert_eq!(recs_def.len(), 4);
    }

    // ── ISSUE-4: Exact block offset_span verification ───────────────────────

    #[test]
    fn decode_data_block_records_exact_rejects_count_mismatch() {
        let ext = sealed_extent(&[b"one", b"two", b"three"]);
        let encoded = encode_extent(StreamId(1), &ext, Compression::Zstd);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        let off_s = footer.offset_index_handle.offset as usize;
        let off_e = footer.offset_index_handle.end_offset().unwrap() as usize;
        let off_idx = decode_offset_index(&footer, &encoded[off_s..off_e]).unwrap();
        let (bs, be) = data_block_byte_range(&footer, &off_idx, 0).unwrap();
        let stored = &encoded[bs as usize..be as usize];

        assert_eq!(
            data_block_offset_span(&footer, &off_idx, 0).unwrap(),
            (0, 3)
        );
        assert!(
            decode_data_block_records_exact(stored, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, 0, 3)
                .is_ok()
        );
        let err =
            decode_data_block_records_exact(stored, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, 0, 4)
                .unwrap_err();
        assert!(err.to_string().contains("offset_span mismatch"), "{err}");
    }

    #[test]
    fn crb_004_snapshot_floor_aligns_straddling_end_offset() {
        // Multi-offset extent: Entry 0 [0..10) ts=1000, Entry 1 [10..20) ts=5000.
        let ext = Extent::with_capacity(ExtentId(20), Offset(0), 4096, Epoch(1));
        ext.append_entry(Bytes::from_static(b"batch-a"), 10, 1000)
            .unwrap();
        ext.append_entry(Bytes::from_static(b"batch-b"), 10, 5000)
            .unwrap();
        ext.seal(None);

        // Straddling end_offset = 15 must floor-align to complete entry boundary 10 so
        // snapshot.actual_end_offset, snapshot.offset_span, and footer.end_offset agree.
        let snap = ExtentFlushSnapshot::from_extent(StreamId(7), &ext, 15);
        assert_eq!(snap.actual_end_offset, 10);
        assert_eq!(snap.offset_span, 10);
        assert_eq!(
            (snap.first_timestamp_ms, snap.max_timestamp_ms),
            (1000, 1000)
        );
        let encoded = snap.encode(Compression::None);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer.end_offset, 10);
        assert_eq!(footer.offset_span, 10);
        assert_eq!(footer.entry_count, 1);

        // Straddling Entry 0 (end_offset = 5) produces an empty snapshot (0..0).
        let empty_snap = ExtentFlushSnapshot::from_extent(StreamId(7), &ext, 5);
        assert_eq!(empty_snap.actual_end_offset, 0);
        assert_eq!(empty_snap.offset_span, 0);
        assert_eq!(
            (empty_snap.first_timestamp_ms, empty_snap.max_timestamp_ms),
            (0, 0)
        );
    }

    #[test]
    fn meta_block_producer_state_round_trip_and_crc_validation() {
        use common::types::EntrySequence;

        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(1));
        ext.append_entry(Bytes::from_static(b"rec-0"), 3, 1000)
            .unwrap();
        ext.append_entry(Bytes::from_static(b"rec-1"), 2, 2000)
            .unwrap();
        ext.seal(None);

        let mut tbl = crate::producer_state::ProducerStateTable::new();
        tbl.record_committed(
            EntrySequence {
                producer_id: 1000,
                producer_epoch: 0,
                base_sequence: 0,
            },
            0,
            3,
            1000,
            50,
            0,
        );
        tbl.record_committed(
            EntrySequence {
                producer_id: 1000,
                producer_epoch: 0,
                base_sequence: 3,
            },
            3,
            2,
            2000,
            51,
            0,
        );
        let ps_bytes = tbl.encode_snapshot(Some(5), 55, 0).unwrap();

        for comp in [Compression::None, Compression::Lz4, Compression::Zstd] {
            let encoded = ExtentFlushSnapshot::from_extent(StreamId(9), &ext, 5)
                .with_producer_state(Some(ps_bytes.clone()))
                .encode(comp);
            let footer = S3ExtentFooter::decode(&encoded).unwrap();
            assert!(footer.meta_block_handle.size > 0);
            let meta_start = footer.meta_block_handle.offset as usize;
            let meta_end = meta_start + footer.meta_block_handle.size as usize;
            let decoded_tbl =
                decode_producer_state_meta_block(&footer, &encoded[meta_start..meta_end])
                    .unwrap()
                    .expect("meta block must decode");
            assert_eq!(decoded_tbl, tbl);

            // Flipping a byte inside the meta block fails CRC validation cleanly.
            let mut corrupt = encoded[meta_start..meta_end].to_vec();
            corrupt[0] ^= 0xFF;
            assert!(decode_producer_state_meta_block(&footer, &corrupt).is_err());
        }
    }
}

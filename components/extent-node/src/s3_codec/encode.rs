use bytes::Bytes;
use common::types::StreamId;

use super::{
    BLOCK_TRAILER_SIZE, BlockHandle, Compression, DEFAULT_S3_DATA_BLOCK_BYTES,
    MIN_COMPRESS_INDEX_BYTES, OFFSET_INDEX_ENTRY_SIZE, OffsetIndexEntry, S3_CHECKSUM_CRC32,
    S3_EXTENT_FOOTER_MAGIC, S3_EXTENT_FOOTER_SIZE, S3_EXTENT_VERSION, S3ExtentFooter,
    TIME_INDEX_ENTRY_SIZE, encode_block_into,
};
use crate::extent::{ENTRY_HEADER_SIZE, Extent, decode_entry_header};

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

use bytes::Bytes;

use super::{
    BLOCK_TRAILER_SIZE, CachedRecord, CodecError, CorruptDataSnafu,
    DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, OFFSET_INDEX_ENTRY_SIZE, OffsetIndexEntry,
    S3ExtentFooter, TIME_INDEX_ENTRY_SIZE, decode_block,
};
use crate::extent::{ENTRY_HEADER_SIZE, decode_entry_header};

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

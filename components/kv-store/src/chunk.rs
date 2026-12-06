//! 64 KiB large-payload chunking helpers for [`KvStore`].
//!
//! MQTT permits payloads up to 256 MiB, while distributed KV backends (TiKV / FoundationDB)
//! perform best with values `<= 64 KiB`. Payloads `<= DEFAULT_INLINE_THRESHOLD` stay inline in
//! metadata values; larger payloads are split into ordered `64 KiB` chunks keyed under
//! `{chunk_prefix}{payload_id_bytes_16}{chunk_idx:u32 BE}`.

use bytes::{BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::{CorruptDataSnafu, InvalidArgumentSnafu, KvError, KvStore, KvWriteOp};

/// Payloads up to 32 KiB are stored inline in metadata values; larger payloads (including
/// 33–64 KiB MQTT Will payloads and up to 256 MiB Retained payloads) are stored in 64 KiB chunks.
pub const DEFAULT_INLINE_THRESHOLD: usize = 32 * 1024;
/// Chunk slice size for payloads exceeding [`DEFAULT_INLINE_THRESHOLD`].
pub const CHUNK_SIZE: usize = 64 * 1024;
/// Maximum MQTT payload length (256 MiB).
pub const MAX_PAYLOAD_BYTES: usize = 256 * 1024 * 1024;
/// Maximum number of chunks written/deleted per single `write_batch` call.
const CHUNKS_PER_BATCH: usize = 64;

const TAG_INLINE: u8 = 0;
const TAG_CHUNKED: u8 = 1;

/// Reference to either an inline payload or a chunked payload stored in [`KvStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PayloadRef {
    Inline(Bytes),
    Chunked {
        payload_id: Uuid,
        total_len: u32,
        chunk_count: u32,
    },
}

impl PayloadRef {
    /// Byte length of the underlying payload.
    pub fn payload_len(&self) -> usize {
        match self {
            PayloadRef::Inline(b) => b.len(),
            PayloadRef::Chunked { total_len, .. } => *total_len as usize,
        }
    }

    /// Encode this reference into `dst`.
    ///
    /// Wire format:
    /// - Inline: `[0u8][len: u32 BE][bytes]`
    /// - Chunked: `[1u8][payload_id: 16B][total_len: u32 BE][chunk_count: u32 BE]`
    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            PayloadRef::Inline(bytes) => {
                dst.put_u8(TAG_INLINE);
                dst.put_u32(bytes.len() as u32);
                dst.extend_from_slice(bytes);
            }
            PayloadRef::Chunked {
                payload_id,
                total_len,
                chunk_count,
            } => {
                dst.put_u8(TAG_CHUNKED);
                dst.extend_from_slice(payload_id.as_bytes());
                dst.put_u32(*total_len);
                dst.put_u32(*chunk_count);
            }
        }
    }

    /// Decode a [`PayloadRef`] from the front of `src`, advancing `src` past the consumed bytes.
    pub fn decode(src: &mut &[u8]) -> Result<Self, KvError> {
        if src.is_empty() {
            return CorruptDataSnafu {
                message: "truncated PayloadRef tag",
            }
            .fail();
        }
        let tag = src[0];
        *src = &src[1..];
        match tag {
            TAG_INLINE => {
                if src.len() < 4 {
                    return CorruptDataSnafu {
                        message: "truncated inline PayloadRef length",
                    }
                    .fail();
                }
                let len = u32::from_be_bytes(src[..4].try_into().unwrap()) as usize;
                *src = &src[4..];
                if src.len() < len {
                    return CorruptDataSnafu {
                        message: format!(
                            "truncated inline PayloadRef body: expected {len}, got {}",
                            src.len()
                        ),
                    }
                    .fail();
                }
                let data = Bytes::copy_from_slice(&src[..len]);
                *src = &src[len..];
                Ok(PayloadRef::Inline(data))
            }
            TAG_CHUNKED => {
                if src.len() < 24 {
                    return CorruptDataSnafu {
                        message: "truncated chunked PayloadRef header",
                    }
                    .fail();
                }
                let payload_id = Uuid::from_slice(&src[..16]).map_err(|e| {
                    CorruptDataSnafu {
                        message: format!("invalid payload_id uuid: {e}"),
                    }
                    .build()
                })?;
                let total_len = u32::from_be_bytes(src[16..20].try_into().unwrap());
                let chunk_count = u32::from_be_bytes(src[20..24].try_into().unwrap());
                *src = &src[24..];
                Ok(PayloadRef::Chunked {
                    payload_id,
                    total_len,
                    chunk_count,
                })
            }
            other => CorruptDataSnafu {
                message: format!("unknown PayloadRef tag {other}"),
            }
            .fail(),
        }
    }
}

/// Build the KV key for one chunk slice: `{chunk_prefix}{payload_id_16B}{chunk_idx:u32 BE}`.
pub fn chunk_key(chunk_prefix: &[u8], payload_id: Uuid, chunk_idx: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(chunk_prefix.len() + 20);
    key.extend_from_slice(chunk_prefix);
    key.extend_from_slice(payload_id.as_bytes());
    key.extend_from_slice(&chunk_idx.to_be_bytes());
    key
}

/// Build the KV prefix covering all chunks for `payload_id`.
pub fn payload_chunks_prefix(chunk_prefix: &[u8], payload_id: Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(chunk_prefix.len() + 16);
    key.extend_from_slice(chunk_prefix);
    key.extend_from_slice(payload_id.as_bytes());
    key
}

/// Store `payload` inline if `<= DEFAULT_INLINE_THRESHOLD`, or split into `64 KiB` chunks written
/// to `kv` under `chunk_prefix` before returning [`PayloadRef::Chunked`].
pub async fn put_chunked_payload(
    kv: &dyn KvStore,
    chunk_prefix: &[u8],
    payload: Bytes,
) -> Result<PayloadRef, KvError> {
    if payload.len() > MAX_PAYLOAD_BYTES {
        return InvalidArgumentSnafu {
            message: format!(
                "payload length {} exceeds max {}",
                payload.len(),
                MAX_PAYLOAD_BYTES
            ),
        }
        .fail();
    }
    if payload.len() <= DEFAULT_INLINE_THRESHOLD {
        return Ok(PayloadRef::Inline(payload));
    }

    let payload_id = Uuid::new_v4();
    let total_len = payload.len() as u32;
    let chunk_count = payload.len().div_ceil(CHUNK_SIZE) as u32;

    let mut idx = 0u32;
    while idx < chunk_count {
        let batch_end = (idx + CHUNKS_PER_BATCH as u32).min(chunk_count);
        let mut ops = Vec::with_capacity((batch_end - idx) as usize);
        for c in idx..batch_end {
            let start = (c as usize) * CHUNK_SIZE;
            let end = (start + CHUNK_SIZE).min(payload.len());
            ops.push(KvWriteOp::Put {
                key: chunk_key(chunk_prefix, payload_id, c),
                value: payload.slice(start..end),
            });
        }
        kv.write_batch(ops).await?;
        idx = batch_end;
    }

    Ok(PayloadRef::Chunked {
        payload_id,
        total_len,
        chunk_count,
    })
}

/// Load a [`PayloadRef`] back into a contiguous [`Bytes`] buffer.
pub async fn load_chunked_payload(
    kv: &dyn KvStore,
    chunk_prefix: &[u8],
    payload_ref: &PayloadRef,
) -> Result<Bytes, KvError> {
    match payload_ref {
        PayloadRef::Inline(bytes) => Ok(bytes.clone()),
        PayloadRef::Chunked {
            payload_id,
            total_len,
            chunk_count,
        } => {
            let prefix = payload_chunks_prefix(chunk_prefix, *payload_id);
            let mut out = BytesMut::with_capacity(*total_len as usize);
            let mut expected_idx = 0u32;

            while expected_idx < *chunk_count {
                let start_key = chunk_key(chunk_prefix, *payload_id, expected_idx);
                let end_key = crate::prefix_end_key(&prefix).unwrap_or_default();
                let remaining = (*chunk_count - expected_idx).min(CHUNKS_PER_BATCH as u32);
                let pairs = kv.scan_range(&start_key, &end_key, remaining).await?;
                if pairs.is_empty() {
                    return CorruptDataSnafu {
                        message: format!(
                            "missing chunk {expected_idx}/{chunk_count} for payload {payload_id}"
                        ),
                    }
                    .fail();
                }
                for (k, v) in pairs {
                    let expected_key = chunk_key(chunk_prefix, *payload_id, expected_idx);
                    if k.as_ref() != expected_key.as_slice() {
                        return CorruptDataSnafu {
                            message: format!(
                                "chunk sequence gap at {expected_idx}/{chunk_count} for payload {payload_id}"
                            ),
                        }
                        .fail();
                    }
                    out.extend_from_slice(&v);
                    expected_idx += 1;
                }
            }

            if out.len() != *total_len as usize {
                return CorruptDataSnafu {
                    message: format!(
                        "chunked payload {payload_id} length mismatch: expected {total_len}, got {}",
                        out.len()
                    ),
                }
                .fail();
            }
            Ok(out.freeze())
        }
    }
}

/// Delete all chunk keys associated with a [`PayloadRef::Chunked`] (no-op for [`PayloadRef::Inline`]).
pub async fn delete_chunked_payload(
    kv: &dyn KvStore,
    chunk_prefix: &[u8],
    payload_ref: &PayloadRef,
) -> Result<(), KvError> {
    let PayloadRef::Chunked {
        payload_id,
        chunk_count,
        ..
    } = payload_ref
    else {
        return Ok(());
    };

    let mut idx = 0u32;
    while idx < *chunk_count {
        let batch_end = (idx + CHUNKS_PER_BATCH as u32).min(*chunk_count);
        let ops: Vec<KvWriteOp> = (idx..batch_end)
            .map(|c| KvWriteOp::Delete {
                key: chunk_key(chunk_prefix, *payload_id, c),
            })
            .collect();
        kv.write_batch(ops).await?;
        idx = batch_end;
    }
    Ok(())
}

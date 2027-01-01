//! Retained record value codec and WAL frame accounting.

use broker_core::errors::{BrokerError, InternalSnafu};
use broker_core::record_batch::MqttRecordMetadata;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use partition_client::{Condition, Key, Mutation};

const ROW_GENERATION: &[u8] = b"v";
pub(super) const GENERATION_V1: &[u8] = &[1];

/// Version tag for [`RetainedRecordValue`] (kept separate from `partition_api::ordered::VERSION`).
const VALUE_CODEC_VERSION: u8 = 1;

// Exact WAL batch framing overhead constants mirroring `components/partition-server/src/codec.rs`.
const WAL_FRAME_HEADER: usize = 52;
const WAL_ROW_OVERHEAD: usize = 26;
const WAL_VALUE_HEADER: usize = 17;
const WAL_REVISION_KEY_LEN: usize = 2;
const WAL_REVISION_VAL_LEN: usize = 8;
const WAL_RECEIPT_VAL_LEN: usize = 48;
const WAL_KEY_FIXED_PREFIX: usize = 8; // version (1) + tag (1) + table (4) + ns (2)
const WAL_KEY_GROUP_TERM: usize = 2; // 0x00 0x00
const WAL_RECEIPT_ID_LEN: usize = 16;

pub(super) fn generation_key(key: &Key) -> Key {
    Key {
        row: Bytes::from_static(ROW_GENERATION),
        ..key.clone()
    }
}

pub(super) fn guarded_batch(current: Mutation, condition: Condition) -> [Mutation; 2] {
    let guard = Mutation::put(
        generation_key(&current.key),
        Bytes::from_static(GENERATION_V1),
    )
    .when(condition);
    [current, guard]
}

/// Versioned retained record value stored under `ROW_CURRENT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct RetainedRecordValue {
    pub(super) timestamp_ms: u64,
    pub(super) metadata: MqttRecordMetadata,
    pub(super) payload: Bytes,
}

impl RetainedRecordValue {
    pub(super) fn encode(&self) -> Bytes {
        let metadata_bytes = self.metadata.encode();
        let cap = 1 + 8 + 4 + metadata_bytes.len() + 4 + self.payload.len();
        let mut buf = BytesMut::with_capacity(cap);
        buf.put_u8(VALUE_CODEC_VERSION);
        buf.put_u64(self.timestamp_ms);
        buf.put_u32(metadata_bytes.len() as u32);
        buf.extend_from_slice(&metadata_bytes);
        buf.put_u32(self.payload.len() as u32);
        buf.extend_from_slice(&self.payload);
        buf.freeze()
    }

    pub(super) fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let corrupt = |msg: &str| {
            InternalSnafu {
                message: format!("corrupt retained KV value: {msg}"),
            }
            .build()
        };
        if src.len() < 1 + 8 + 4 + 4 {
            return Err(corrupt("truncated header"));
        }
        let version = src.get_u8();
        if version != VALUE_CODEC_VERSION {
            return Err(corrupt(&format!("unsupported codec version {version}")));
        }
        let timestamp_ms = src.get_u64();
        let metadata_len = src.get_u32() as usize;
        if src.len() < metadata_len + 4 {
            return Err(corrupt("truncated metadata"));
        }
        let raw_metadata = src.split_to(metadata_len);
        let metadata = MqttRecordMetadata::decode(&raw_metadata)
            .ok_or_else(|| corrupt("invalid MqttRecordMeta"))?;
        let payload_len = src.get_u32() as usize;
        if src.len() != payload_len {
            return Err(corrupt("payload length mismatch"));
        }
        Ok(Self {
            timestamp_ms,
            metadata,
            payload: src,
        })
    }
}

fn encoded_group_len(key: &Key) -> usize {
    let escaped_pk_len: usize = key
        .partition
        .key
        .iter()
        .map(|&b| if b == 0 { 2 } else { 1 })
        .sum();
    WAL_KEY_FIXED_PREFIX + escaped_pk_len + WAL_KEY_GROUP_TERM
}

/// Exact WAL frame size for one put, including the revision, receipt and value header.
pub fn estimate_single_put_wal_bytes(key: &Key, encoded_value_len: usize) -> usize {
    let group_len = encoded_group_len(key);
    let encoded_key_len = group_len + key.row.len();
    let receipt_key_len = group_len + WAL_RECEIPT_ID_LEN;

    WAL_FRAME_HEADER
        .saturating_add(WAL_ROW_OVERHEAD * 2)
        .saturating_add(WAL_REVISION_KEY_LEN + WAL_REVISION_VAL_LEN)
        .saturating_add(receipt_key_len + WAL_RECEIPT_VAL_LEN)
        .saturating_add(WAL_ROW_OVERHEAD + encoded_key_len)
        .saturating_add(WAL_VALUE_HEADER)
        .saturating_add(encoded_value_len)
}

/// Exact two-row retained put budget, including the non-expiring generation row.
pub fn estimate_retained_put_wal_bytes(key: &Key, encoded_value_len: usize) -> usize {
    estimate_single_put_wal_bytes(key, encoded_value_len)
        .saturating_add(WAL_ROW_OVERHEAD + encoded_group_len(key) + ROW_GENERATION.len())
        .saturating_add(WAL_VALUE_HEADER + GENERATION_V1.len())
}

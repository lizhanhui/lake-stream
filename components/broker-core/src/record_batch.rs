use bytes::{BufMut, Bytes, BytesMut};
use common::types::TimestampType;
use crc_fast::CrcAlgorithm;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions,
    TimestampType as KafkaTimestampType,
};

use crate::errors::{BrokerError, InvalidRecordBatchSnafu};

/// Minimum byte length of a Kafka `RecordBatch` v2 header (magic = 2).
pub const RECORD_BATCH_V2_HEADER_LEN: usize = 61;

/// Byte offsets inside a Kafka `RecordBatch` v2 frame.
const OFF_BASE_OFFSET: usize = 0;
const OFF_BATCH_LENGTH: usize = 8;
const OFF_LEADER_EPOCH: usize = 12;
const OFF_MAGIC: usize = 16;
const OFF_CRC: usize = 17;
const OFF_ATTRIBUTES: usize = 21;
const OFF_LAST_OFFSET_DELTA: usize = 23;
const OFF_FIRST_TIMESTAMP: usize = 27;
const OFF_MAX_TIMESTAMP: usize = 35;
const OFF_PRODUCER_ID: usize = 43;
const OFF_PRODUCER_EPOCH: usize = 51;
const OFF_BASE_SEQUENCE: usize = 53;
const OFF_RECORDS_COUNT: usize = 57;

/// Sentinel `producer_id` indicating a non-idempotent `RecordBatch v2`.
pub const NO_PRODUCER_ID: i64 = -1;
/// Sentinel `producer_epoch` indicating a non-idempotent `RecordBatch v2`.
pub const NO_PRODUCER_EPOCH: i16 = -1;
/// Sentinel `base_sequence` indicating a non-idempotent `RecordBatch v2`.
pub const NO_SEQUENCE: i32 = -1;

const ATTR_TIMESTAMP_TYPE_BIT: u16 = 1 << 3;
const ATTR_COMPRESSION_MASK: u16 = 0x07;

/// Advance a non-negative Kafka producer sequence number by `increment`, wrapping modulo
/// `2^31` (`i32::MAX -> 0`) identically to Apache Kafka's `DefaultRecordBatch.incrementSequence`.
#[inline]
pub const fn increment_sequence(sequence: i32, increment: i32) -> i32 {
    debug_assert!(sequence >= 0 && increment >= 0);
    (((sequence as u64) + (increment as u64)) & 0x7FFF_FFFF) as i32
}

/// Compact producer header fields extracted from a stored `RecordBatch v2` without decompression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchProducerHeader {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub last_sequence: i32,
    pub last_offset_delta: i32,
}

/// Extract idempotent producer metadata from a stored `RecordBatch v2` slice (`producer_id >= 0`).
/// Returns `None` for non-idempotent batches (`producer_id < 0`) or malformed headers.
#[inline]
pub fn extract_record_batch_producer_header(raw: &[u8]) -> Option<BatchProducerHeader> {
    if raw.len() < RECORD_BATCH_V2_HEADER_LEN || (raw[OFF_MAGIC] as i8) != 2 {
        return None;
    }
    let producer_id =
        i64::from_be_bytes(raw[OFF_PRODUCER_ID..OFF_PRODUCER_ID + 8].try_into().ok()?);
    if producer_id < 0 {
        return None;
    }
    let producer_epoch = i16::from_be_bytes(
        raw[OFF_PRODUCER_EPOCH..OFF_PRODUCER_EPOCH + 2]
            .try_into()
            .ok()?,
    );
    let base_sequence = i32::from_be_bytes(
        raw[OFF_BASE_SEQUENCE..OFF_BASE_SEQUENCE + 4]
            .try_into()
            .ok()?,
    );
    let last_offset_delta = i32::from_be_bytes(
        raw[OFF_LAST_OFFSET_DELTA..OFF_LAST_OFFSET_DELTA + 4]
            .try_into()
            .ok()?,
    );
    if producer_epoch < 0 || base_sequence < 0 || last_offset_delta < 0 {
        return None;
    }
    Some(BatchProducerHeader {
        producer_id,
        producer_epoch,
        base_sequence,
        last_sequence: increment_sequence(base_sequence, last_offset_delta),
        last_offset_delta,
    })
}

/// Zero-decompression validated Kafka `RecordBatch` v2 slice ready for LakeStream append.
#[derive(Debug, Clone)]
pub struct ValidatedRecordBatch {
    /// Raw untouched `RecordBatch` bytes (zero-copy slice from the Kafka request buffer).
    pub raw: Bytes,
    /// Number of logical offsets spanned by this batch (`lastOffsetDelta + 1 >= 1`).
    pub offset_span: u32,
    /// Client-supplied `maxTimestamp` clamped to `>= 0` (used for LakeStream `CreateTime` indexing).
    pub timestamp_ms: u64,
    /// Number of records declared in the batch header.
    pub record_count: u32,
    /// Producer ID (`-1` for non-idempotent batches, `>= 0` for idempotent batches).
    pub producer_id: i64,
    /// Producer epoch (`-1` for non-idempotent batches, `>= 0` for idempotent batches).
    pub producer_epoch: i16,
    /// Base sequence number (`>= 0` when `producer_id >= 0`).
    pub base_sequence: i32,
    /// Last offset delta (`>= 0`).
    pub last_offset_delta: i32,
}

impl ValidatedRecordBatch {
    #[inline]
    pub const fn is_idempotent(&self) -> bool {
        self.producer_id >= 0
    }

    /// Inclusive last sequence number for an idempotent batch (`increment_sequence(base_sequence, last_offset_delta)`).
    #[inline]
    pub const fn last_sequence(&self) -> i32 {
        if self.producer_id >= 0 && self.base_sequence >= 0 && self.last_offset_delta >= 0 {
            increment_sequence(self.base_sequence, self.last_offset_delta)
        } else {
            NO_SEQUENCE
        }
    }
}

/// Validate exactly one encoded magic-v2 batch, without decompressing its records.
/// Native MQTT batches have no Kafka Produce API version.
pub fn parse_and_validate_record_batch(
    raw: Bytes,
    max_message_bytes: usize,
) -> Result<ValidatedRecordBatch, BrokerError> {
    validate_batch(raw, max_message_bytes, None)
}

pub fn validate_produce_batch(
    raw: Bytes,
    max_message_bytes: usize,
    version: i16,
) -> Result<ValidatedRecordBatch, BrokerError> {
    validate_batch(raw, max_message_bytes, Some(version))
}

fn validate_batch(
    raw: Bytes,
    max_message_bytes: usize,
    produce_version: Option<i16>,
) -> Result<ValidatedRecordBatch, BrokerError> {
    let rem = raw.len();
    if rem == 0 {
        return crate::errors::InvalidBatchCountSnafu.fail();
    }
    if rem < RECORD_BATCH_V2_HEADER_LEN {
        return InvalidRecordBatchSnafu {
            message: format!("truncated RecordBatch header: {rem} < {RECORD_BATCH_V2_HEADER_LEN}"),
        }
        .fail();
    }

    let slice = &raw[..];
    let batch_length = i32::from_be_bytes(
        slice[OFF_BATCH_LENGTH..OFF_BATCH_LENGTH + 4]
            .try_into()
            .unwrap(),
    );
    if batch_length < (RECORD_BATCH_V2_HEADER_LEN - 12) as i32 {
        return InvalidRecordBatchSnafu {
            message: format!("invalid batchLength {batch_length} (< 49)"),
        }
        .fail();
    }
    let batch_total_len = 12usize + batch_length as usize;
    if batch_total_len > rem {
        return InvalidRecordBatchSnafu {
            message: format!(
                "truncated RecordBatch body: declared {batch_total_len} bytes, only {rem} remaining"
            ),
        }
        .fail();
    }
    if batch_total_len != rem {
        return crate::errors::InvalidBatchCountSnafu.fail();
    }
    if batch_total_len > max_message_bytes {
        return crate::errors::MessageTooLargeSnafu {
            actual_bytes: batch_total_len,
            max_bytes: max_message_bytes,
        }
        .fail();
    }

    let magic = slice[OFF_MAGIC] as i8;
    if magic != 2 {
        return InvalidRecordBatchSnafu {
            message: format!("unsupported RecordBatch magic {magic} (only magic v2 supported)"),
        }
        .fail();
    }

    let expected_crc = u32::from_be_bytes(slice[OFF_CRC..OFF_CRC + 4].try_into().unwrap());
    let actual_crc = crc_fast::checksum(
        CrcAlgorithm::Crc32Iscsi,
        &slice[OFF_ATTRIBUTES..batch_total_len],
    ) as u32;
    if actual_crc != expected_crc {
        return InvalidRecordBatchSnafu {
            message: format!(
                "RecordBatch CRC32C mismatch: header={expected_crc:#010x}, computed={actual_crc:#010x}"
            ),
        }
        .fail();
    }

    let attributes = u16::from_be_bytes(
        slice[OFF_ATTRIBUTES..OFF_ATTRIBUTES + 2]
            .try_into()
            .unwrap(),
    );
    let compression = attributes & ATTR_COMPRESSION_MASK;
    if compression > 4 {
        return InvalidRecordBatchSnafu {
            message: format!("unknown RecordBatch compression codec {compression}"),
        }
        .fail();
    }
    if compression == 4 && produce_version.is_some_and(|v| v < 7) {
        return crate::errors::UnsupportedCompressionSnafu.fail();
    }
    // KBC-009: Transactions and control batches are not supported in MVP.
    if (attributes & (1 << 4)) != 0 {
        return InvalidRecordBatchSnafu {
            message: "transactional RecordBatch is not supported in MVP",
        }
        .fail();
    }
    if (attributes & (1 << 5)) != 0 {
        return InvalidRecordBatchSnafu {
            message: "control RecordBatch is not allowed on Produce",
        }
        .fail();
    }

    let last_offset_delta = i32::from_be_bytes(
        slice[OFF_LAST_OFFSET_DELTA..OFF_LAST_OFFSET_DELTA + 4]
            .try_into()
            .unwrap(),
    );
    if last_offset_delta < 0 {
        return InvalidRecordBatchSnafu {
            message: format!("negative lastOffsetDelta {last_offset_delta}"),
        }
        .fail();
    }

    let record_count = i32::from_be_bytes(
        slice[OFF_RECORDS_COUNT..OFF_RECORDS_COUNT + 4]
            .try_into()
            .unwrap(),
    );
    if record_count <= 0 {
        return InvalidRecordBatchSnafu {
            message: format!("invalid recordsCount {record_count} (must be >= 1)"),
        }
        .fail();
    }
    if record_count > 0 && last_offset_delta < record_count - 1 {
        return InvalidRecordBatchSnafu {
            message: format!(
                "lastOffsetDelta ({last_offset_delta}) < recordsCount - 1 ({})",
                record_count - 1
            ),
        }
        .fail();
    }

    let producer_id = i64::from_be_bytes(
        slice[OFF_PRODUCER_ID..OFF_PRODUCER_ID + 8]
            .try_into()
            .unwrap(),
    );
    let producer_epoch = i16::from_be_bytes(
        slice[OFF_PRODUCER_EPOCH..OFF_PRODUCER_EPOCH + 2]
            .try_into()
            .unwrap(),
    );
    let base_sequence = i32::from_be_bytes(
        slice[OFF_BASE_SEQUENCE..OFF_BASE_SEQUENCE + 4]
            .try_into()
            .unwrap(),
    );
    if producer_id < NO_PRODUCER_ID {
        return InvalidRecordBatchSnafu {
            message: format!("invalid negative producerId {producer_id} (< -1)"),
        }
        .fail();
    }
    if producer_id >= 0 {
        if producer_epoch < 0 {
            return InvalidRecordBatchSnafu {
                message: format!(
                    "invalid negative producerEpoch {producer_epoch} for producerId {producer_id}"
                ),
            }
            .fail();
        }
        if base_sequence < 0 {
            return InvalidRecordBatchSnafu {
                message: format!(
                    "invalid negative baseSequence {base_sequence} for producerId {producer_id}"
                ),
            }
            .fail();
        }
        if last_offset_delta != record_count - 1 {
            return InvalidRecordBatchSnafu {
                message: format!(
                    "idempotent RecordBatch lastOffsetDelta ({last_offset_delta}) != recordsCount - 1 ({})",
                    record_count - 1
                ),
            }
            .fail();
        }
    }

    let max_ts = i64::from_be_bytes(
        slice[OFF_MAX_TIMESTAMP..OFF_MAX_TIMESTAMP + 8]
            .try_into()
            .unwrap(),
    );
    let first_ts = i64::from_be_bytes(
        slice[OFF_FIRST_TIMESTAMP..OFF_FIRST_TIMESTAMP + 8]
            .try_into()
            .unwrap(),
    );
    let chosen_ts = if max_ts >= 0 {
        max_ts as u64
    } else if first_ts >= 0 {
        first_ts as u64
    } else {
        0
    };

    let offset_span = (last_offset_delta as u32).checked_add(1).ok_or_else(|| {
        InvalidRecordBatchSnafu {
            message: "lastOffsetDelta overflow",
        }
        .build()
    })?;

    Ok(ValidatedRecordBatch {
        raw,
        offset_span,
        timestamp_ms: chosen_ts,
        record_count: record_count as u32,
        producer_id,
        producer_epoch,
        base_sequence,
        last_offset_delta,
    })
}

/// Append a stored `RecordBatch v2` into `dst` and patch its wire header for Kafka `Fetch`:
///
/// - **Always**: patches `baseOffset` (`bytes[0..8]`) and `partitionLeaderEpoch` (`bytes[12..16]`),
///   which sit **outside** the CRC32C coverage range (`[21..]`).
/// - **`TimestampType::CreateTime`**: zero decompression and **zero CRC recomputation**.
/// - **`TimestampType::LogAppendTime`**: sets `attributes` bit 3 (`LogAppendTime`), writes the
///   LakeStream-assigned `log_append_time_ms` into `maxTimestamp` (`bytes[35..43]`), and updates
///   `CRC32C` (`bytes[17..21]`) — still with **zero decompression**.
pub fn patch_record_batch_for_fetch(
    raw: &[u8],
    base_offset: i64,
    leader_epoch: i32,
    timestamp_type: TimestampType,
    log_append_time_ms: i64,
    dst: &mut BytesMut,
) -> Result<(), BrokerError> {
    if raw.len() < RECORD_BATCH_V2_HEADER_LEN {
        return InvalidRecordBatchSnafu {
            message: format!(
                "stored RecordBatch too small ({} < {RECORD_BATCH_V2_HEADER_LEN})",
                raw.len()
            ),
        }
        .fail();
    }

    let start = dst.len();
    dst.extend_from_slice(raw);
    let batch = &mut dst[start..];

    batch[OFF_BASE_OFFSET..OFF_BASE_OFFSET + 8].copy_from_slice(&base_offset.to_be_bytes());
    batch[OFF_LEADER_EPOCH..OFF_LEADER_EPOCH + 4].copy_from_slice(&leader_epoch.to_be_bytes());

    if timestamp_type == TimestampType::LogAppendTime {
        let attrs = u16::from_be_bytes(
            batch[OFF_ATTRIBUTES..OFF_ATTRIBUTES + 2]
                .try_into()
                .unwrap(),
        ) | ATTR_TIMESTAMP_TYPE_BIT;
        batch[OFF_ATTRIBUTES..OFF_ATTRIBUTES + 2].copy_from_slice(&attrs.to_be_bytes());
        batch[OFF_MAX_TIMESTAMP..OFF_MAX_TIMESTAMP + 8]
            .copy_from_slice(&log_append_time_ms.to_be_bytes());
        let new_crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &batch[OFF_ATTRIBUTES..]) as u32;
        batch[OFF_CRC..OFF_CRC + 4].copy_from_slice(&new_crc.to_be_bytes());
    }

    Ok(())
}

/// Reserved Record header carrying compact MQTT metadata on canonical batches.
pub const MQTT_META_HEADER_KEY: &str = "__ls_mqtt";
/// Reserved Record header tagging secondary wildcard-bound Kafka copies so MQTT `StreamTailer`
/// skips them and avoids duplicate delivery on overlapping bindings.
pub const COPY_HEADER_KEY: &str = "__ls_copy";
/// Reserved Record header preserving the original MQTT routing topic when appended into a
/// wildcard-bound Kafka stream.
pub const TOPIC_HEADER_KEY: &str = "__ls_topic";

/// Compact MQTT metadata carried inside `Record.headers["__ls_mqtt"]`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MqttRecordMetadata {
    pub qos: u8,
    pub retain: bool,
    pub payload_format_indicator: Option<u8>,
    pub expiry_at_ms: Option<u64>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
    /// Publishing MQTT ClientID (used to enforce MQTT v5 `no_local` across brokers).
    pub publisher_client_id: Option<String>,
}

impl MqttRecordMetadata {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(32);
        buf.put_u8(2); // version = 2 (adds optional trailing publisher_client_id)
        let mut flags = self.qos & 0x03;
        if self.retain {
            flags |= 1 << 2;
        }
        if self.payload_format_indicator.is_some() {
            flags |= 1 << 3;
        }
        if self.expiry_at_ms.is_some() {
            flags |= 1 << 4;
        }
        if self.content_type.is_some() {
            flags |= 1 << 5;
        }
        if self.response_topic.is_some() {
            flags |= 1 << 6;
        }
        if self.correlation_data.is_some() {
            flags |= 1 << 7;
        }
        buf.put_u8(flags);
        if let Some(pfi) = self.payload_format_indicator {
            buf.put_u8(pfi);
        }
        if let Some(exp) = self.expiry_at_ms {
            buf.put_u64(exp);
        }
        if let Some(ref ct) = self.content_type {
            let len = ct.len().min(u16::MAX as usize);
            buf.put_u16(len as u16);
            buf.extend_from_slice(&ct.as_bytes()[..len]);
        }
        if let Some(ref rt) = self.response_topic {
            let len = rt.len().min(u16::MAX as usize);
            buf.put_u16(len as u16);
            buf.extend_from_slice(&rt.as_bytes()[..len]);
        }
        if let Some(ref cd) = self.correlation_data {
            buf.put_u32(cd.len() as u32);
            buf.extend_from_slice(cd);
        }
        let prop_count = self.user_properties.len().min(u16::MAX as usize);
        buf.put_u16(prop_count as u16);
        for (k, v) in self.user_properties.iter().take(prop_count) {
            let klen = k.len().min(u16::MAX as usize);
            buf.put_u16(klen as u16);
            buf.extend_from_slice(&k.as_bytes()[..klen]);
            let vlen = v.len().min(u16::MAX as usize);
            buf.put_u16(vlen as u16);
            buf.extend_from_slice(&v.as_bytes()[..vlen]);
        }
        if let Some(ref pub_cid) = self.publisher_client_id {
            let len = pub_cid.len().min(u16::MAX as usize);
            buf.put_u16(len as u16);
            buf.extend_from_slice(&pub_cid.as_bytes()[..len]);
        } else {
            buf.put_u16(0);
        }
        buf.freeze()
    }

    pub fn decode(mut src: &[u8]) -> Option<Self> {
        if src.len() < 2 || (src[0] != 1 && src[0] != 2) {
            return None;
        }
        let version = src[0];
        let flags = src[1];
        src = &src[2..];
        let qos = flags & 0x03;
        let retain = (flags & (1 << 2)) != 0;
        let payload_format_indicator = if (flags & (1 << 3)) != 0 {
            let v = *src.first()?;
            src = &src[1..];
            Some(v)
        } else {
            None
        };
        let expiry_at_ms = if (flags & (1 << 4)) != 0 {
            if src.len() < 8 {
                return None;
            }
            let v = u64::from_be_bytes(src[..8].try_into().ok()?);
            src = &src[8..];
            Some(v)
        } else {
            None
        };
        let content_type = if (flags & (1 << 5)) != 0 {
            Some(read_u16_string(&mut src)?)
        } else {
            None
        };
        let response_topic = if (flags & (1 << 6)) != 0 {
            Some(read_u16_string(&mut src)?)
        } else {
            None
        };
        let correlation_data = if (flags & (1 << 7)) != 0 {
            if src.len() < 4 {
                return None;
            }
            let len = u32::from_be_bytes(src[..4].try_into().ok()?) as usize;
            src = &src[4..];
            if src.len() < len {
                return None;
            }
            let b = Bytes::copy_from_slice(&src[..len]);
            src = &src[len..];
            Some(b)
        } else {
            None
        };
        if src.len() < 2 {
            return None;
        }
        let prop_count = u16::from_be_bytes(src[..2].try_into().ok()?) as usize;
        src = &src[2..];
        let mut user_properties = Vec::with_capacity(prop_count);
        for _ in 0..prop_count {
            let k = read_u16_string(&mut src)?;
            let v = read_u16_string(&mut src)?;
            user_properties.push((k, v));
        }
        let publisher_client_id = if version >= 2 && src.len() >= 2 {
            let cid = read_u16_string(&mut src)?;
            if cid.is_empty() { None } else { Some(cid) }
        } else {
            None
        };
        Some(Self {
            qos,
            retain,
            payload_format_indicator,
            expiry_at_ms,
            content_type,
            response_topic,
            correlation_data,
            user_properties,
            publisher_client_id,
        })
    }
}

fn read_u16_string(src: &mut &[u8]) -> Option<String> {
    if src.len() < 2 {
        return None;
    }
    let len = u16::from_be_bytes(src[..2].try_into().ok()?) as usize;
    *src = &src[2..];
    if src.len() < len {
        return None;
    }
    let s = std::str::from_utf8(&src[..len]).ok()?.to_string();
    *src = &src[len..];
    Some(s)
}

/// Zero-allocation topic peek directly into an uncompressed single-record `RecordBatch v2`.
///
/// For `AdaptiveTrieGeneralization` streams where each MQTT message is stored as a single-record
/// uncompressed `CanonicalMessage` with `key = full_topic_utf8`, this borrows `&str` directly
/// past the 61-byte batch header (~15 ns, 0 allocations) so non-matching wildcard entries can be
/// skipped before full record decoding.
#[inline]
pub fn peek_canonical_topic(raw: &[u8]) -> Option<&str> {
    if raw.len() <= RECORD_BATCH_V2_HEADER_LEN || (raw[OFF_MAGIC] as i8) != 2 {
        return None;
    }
    let attrs = u16::from_be_bytes(raw[OFF_ATTRIBUTES..OFF_ATTRIBUTES + 2].try_into().ok()?);
    if (attrs & ATTR_COMPRESSION_MASK) != 0 {
        return None;
    }
    let count = i32::from_be_bytes(
        raw[OFF_RECORDS_COUNT..OFF_RECORDS_COUNT + 4]
            .try_into()
            .ok()?,
    );
    if count != 1 {
        return None;
    }

    let mut pos = RECORD_BATCH_V2_HEADER_LEN;
    let _rec_len = decode_zigzag_varint(raw, &mut pos)?;
    if pos >= raw.len() {
        return None;
    }
    pos += 1; // record attributes (i8)
    let _ts_delta = decode_zigzag_varint(raw, &mut pos)?;
    let _off_delta = decode_zigzag_varint(raw, &mut pos)?;
    let key_len = decode_zigzag_varint(raw, &mut pos)?;
    if key_len <= 0 {
        return None;
    }
    let key_len = key_len as usize;
    if pos + key_len > raw.len() {
        return None;
    }
    std::str::from_utf8(&raw[pos..pos + key_len]).ok()
}

#[inline]
fn decode_zigzag_varint(buf: &[u8], pos: &mut usize) -> Option<i64> {
    let mut raw: u64 = 0;
    let mut shift = 0u32;
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        raw |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    Some(((raw >> 1) as i64) ^ -((raw & 1) as i64))
}

/// Protocol-agnostic message envelope for cross-protocol interoperability
/// (e.g., future MQTT / AMQP 0-9-1 / Core NATS producers & consumers reading/writing
/// the same LakeStream partitions stored as `RecordBatch v2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalMessage {
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Option<Bytes>)>,
    pub timestamp_ms: i64,
}

/// Encode a [`CanonicalMessage`] into a single-record uncompressed Kafka `RecordBatch v2`
/// (`offset_span = 1`).
pub fn encode_canonical_to_record_batch(msg: &CanonicalMessage) -> Result<Bytes, BrokerError> {
    let mut headers = IndexMap::with_capacity(msg.headers.len());
    for (k, v) in &msg.headers {
        headers.insert(StrBytes::from_string(k.clone()), v.clone());
    }
    let rec = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: 0,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: KafkaTimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp: msg.timestamp_ms,
        key: msg.key.clone(),
        value: msg.value.clone(),
        headers,
    };
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        &[rec],
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .map_err(|e| {
        InvalidRecordBatchSnafu {
            message: format!("encode canonical message to RecordBatch v2: {e}"),
        }
        .build()
    })?;
    Ok(buf.freeze())
}

/// Decode a stored `RecordBatch v2` into protocol-agnostic [`CanonicalMessage`] items.
pub fn decode_record_batch_to_canonical(
    mut raw: Bytes,
) -> Result<Vec<(i64 /* offset */, CanonicalMessage)>, BrokerError> {
    let record_set = RecordBatchDecoder::decode(&mut raw).map_err(|e| {
        InvalidRecordBatchSnafu {
            message: format!("decode RecordBatch v2 to canonical messages: {e}"),
        }
        .build()
    })?;

    Ok(record_set
        .records
        .into_iter()
        .map(|r| {
            let headers = r
                .headers
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect();
            (
                r.offset,
                CanonicalMessage {
                    key: r.key,
                    value: r.value,
                    headers,
                    timestamp_ms: r.timestamp,
                },
            )
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_sample_batch(compression: Compression, count: usize) -> Bytes {
        let records: Vec<Record> = (0..count as i64)
            .map(|i| Record {
                transactional: false,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: 0,
                producer_id: -1,
                producer_epoch: -1,
                timestamp_type: KafkaTimestampType::Creation,
                offset: i,
                sequence: i as i32,
                timestamp: 1_700_000_000_000 + i * 10,
                key: Some(Bytes::from(format!("key-{i}"))),
                value: Some(Bytes::from(format!("val-{i}"))),
                headers: IndexMap::new(),
            })
            .collect();
        let mut buf = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut buf,
            &records,
            &RecordEncodeOptions {
                version: 2,
                compression,
            },
        )
        .unwrap();
        buf.freeze()
    }

    #[test]
    fn validate_and_patch_create_time_all_codecs() {
        for codec in [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let raw = build_sample_batch(codec, 5);
            let validated = parse_and_validate_record_batch(raw, 1024 * 1024).unwrap();
            assert_eq!(validated.offset_span, 5);
            assert_eq!(validated.record_count, 5);
            assert_eq!(validated.timestamp_ms, 1_700_000_000_040);

            // Patch for Fetch on CreateTime topic (zero CRC recomputation)
            let mut out = BytesMut::new();
            patch_record_batch_for_fetch(
                &validated.raw,
                420,
                7,
                TimestampType::CreateTime,
                0,
                &mut out,
            )
            .unwrap();
            let mut patched = out.freeze();
            let decoded = RecordBatchDecoder::decode(&mut patched).unwrap();
            assert_eq!(decoded.records.len(), 5);
            assert_eq!(decoded.records[0].offset, 420);
            assert_eq!(decoded.records[4].offset, 424);
            assert_eq!(decoded.records[0].partition_leader_epoch, 7);
        }
    }

    #[test]
    fn patch_log_append_time_updates_timestamp_and_crc() {
        let raw = build_sample_batch(Compression::Zstd, 3);
        let validated = parse_and_validate_record_batch(raw, 1024 * 1024).unwrap();
        let mut out = BytesMut::new();
        patch_record_batch_for_fetch(
            &validated.raw,
            100,
            2,
            TimestampType::LogAppendTime,
            1_800_000_000_999,
            &mut out,
        )
        .unwrap();
        let mut patched = out.freeze();
        // Verify CRC passes and LogAppendTime bit is set
        let info = RecordBatchDecoder::decode_batch_info(&mut patched.clone()).unwrap();
        assert_eq!(info.len(), 1);
        assert_eq!(info[0].min_offset, 100);
        assert_eq!(info[0].timestamp_type, KafkaTimestampType::LogAppend);
        let max_ts = i64::from_be_bytes(
            patched[OFF_MAX_TIMESTAMP..OFF_MAX_TIMESTAMP + 8]
                .try_into()
                .unwrap(),
        );
        assert_eq!(max_ts, 1_800_000_000_999);
        // Full decode also succeeds
        let decoded = RecordBatchDecoder::decode(&mut patched).unwrap();
        assert_eq!(decoded.records.len(), 3);
    }

    #[test]
    fn produce_checks_encoded_size_cardinality_and_codec_version() {
        let raw = build_sample_batch(Compression::Zstd, 3);
        let n = raw.len();
        let parsed = validate_produce_batch(raw.clone(), n, 7).unwrap();
        assert_eq!(parsed.raw, raw);
        assert_eq!(parsed.offset_span, 3);
        assert!(matches!(
            validate_produce_batch(raw.clone(), n - 1, 7),
            Err(BrokerError::MessageTooLarge { .. })
        ));
        assert!(matches!(
            validate_produce_batch(raw.clone(), n, 6),
            Err(BrokerError::UnsupportedCompression { .. })
        ));
        for bad in [
            Bytes::new(),
            Bytes::from([raw.as_ref(), raw.as_ref()].concat()),
            Bytes::from([raw.as_ref(), b"x"].concat()),
        ] {
            assert!(matches!(
                validate_produce_batch(bad, 2 * n, 7),
                Err(BrokerError::InvalidBatchCount { .. })
            ));
        }
        assert!(validate_produce_batch(raw.slice(..n - 1), n, 7).is_err());
    }

    #[test]
    fn rejects_corrupt_crc_and_oversized_batch() {
        let mut raw = BytesMut::from(&build_sample_batch(Compression::None, 2)[..]);
        let last = raw.len() - 1;
        raw[last] ^= 0xFF;
        assert!(parse_and_validate_record_batch(raw.freeze(), 1024 * 1024).is_err());

        let valid = build_sample_batch(Compression::None, 2);
        assert!(parse_and_validate_record_batch(valid, 32).is_err());
    }

    #[test]
    fn canonical_message_round_trip() {
        let msg = CanonicalMessage {
            key: Some(Bytes::from_static(b"dev-42")),
            value: Some(Bytes::from_static(b"{\"temp\":22.5}")),
            headers: vec![
                ("protocol".to_string(), Some(Bytes::from_static(b"mqtt"))),
                ("empty".to_string(), None),
            ],
            timestamp_ms: 1_765_000_000_123,
        };
        let batch = encode_canonical_to_record_batch(&msg).unwrap();
        let validated = parse_and_validate_record_batch(batch.clone(), 1024 * 1024).unwrap();
        assert_eq!(validated.offset_span, 1);

        let mut patched = BytesMut::new();
        patch_record_batch_for_fetch(&batch, 55, 1, TimestampType::CreateTime, 0, &mut patched)
            .unwrap();
        let decoded = decode_record_batch_to_canonical(patched.freeze()).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].0, 55);
        assert_eq!(decoded[0].1, msg);
        assert_eq!(peek_canonical_topic(&batch), Some("dev-42"));

        let meta = MqttRecordMetadata {
            qos: 1,
            retain: true,
            payload_format_indicator: Some(1),
            expiry_at_ms: Some(1_900_000_000_000),
            content_type: Some("application/json".to_string()),
            response_topic: Some("reply/dev-42".to_string()),
            correlation_data: Some(Bytes::from_static(b"corr-9")),
            user_properties: vec![("env".to_string(), "prod".to_string())],
            publisher_client_id: Some("pub-client-1".to_string()),
        };
        let encoded_meta = meta.encode();
        assert_eq!(MqttRecordMetadata::decode(&encoded_meta), Some(meta));
    }

    #[test]
    fn validates_idempotent_producer_headers_and_rejects_malformed() {
        // Valid idempotent batch (pid=1000, epoch=2, base_seq=7, 3 records).
        let records: Vec<Record> = (0..3i64)
            .map(|i| Record {
                transactional: false,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: 0,
                producer_id: 1000,
                producer_epoch: 2,
                timestamp_type: KafkaTimestampType::Creation,
                offset: i,
                sequence: 7 + i as i32,
                timestamp: 1_700_000_000_000 + i,
                key: Some(Bytes::from("k")),
                value: Some(Bytes::from("v")),
                headers: IndexMap::new(),
            })
            .collect();
        let mut buf = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut buf,
            &records,
            &RecordEncodeOptions {
                version: 2,
                compression: Compression::Lz4,
            },
        )
        .unwrap();
        let valid = buf.freeze();

        let parsed = parse_and_validate_record_batch(valid.clone(), 1024 * 1024).unwrap();
        assert!(parsed.is_idempotent());
        assert_eq!(parsed.producer_id, 1000);
        assert_eq!(parsed.producer_epoch, 2);
        assert_eq!(parsed.base_sequence, 7);
        assert_eq!(parsed.last_sequence(), 9);
        assert_eq!(parsed.offset_span, 3);

        // Helper to mutate header bytes and recompute CRC32C.
        let mutate = |f: fn(&mut [u8])| -> Bytes {
            let mut m = BytesMut::from(&valid[..]);
            f(&mut m);
            let crc = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, &m[OFF_ATTRIBUTES..]) as u32;
            m[OFF_CRC..OFF_CRC + 4].copy_from_slice(&crc.to_be_bytes());
            m.freeze()
        };

        // Negative producer_epoch with producer_id >= 0 -> rejected.
        let bad_epoch = mutate(|m| {
            m[OFF_PRODUCER_EPOCH..OFF_PRODUCER_EPOCH + 2].copy_from_slice(&(-1i16).to_be_bytes());
        });
        assert!(parse_and_validate_record_batch(bad_epoch, 1024 * 1024).is_err());

        // Negative base_sequence with producer_id >= 0 -> rejected.
        let bad_seq = mutate(|m| {
            m[OFF_BASE_SEQUENCE..OFF_BASE_SEQUENCE + 4].copy_from_slice(&(-1i32).to_be_bytes());
        });
        assert!(parse_and_validate_record_batch(bad_seq, 1024 * 1024).is_err());

        // lastOffsetDelta != recordCount - 1 for idempotent batch -> rejected.
        let bad_delta = mutate(|m| {
            m[OFF_LAST_OFFSET_DELTA..OFF_LAST_OFFSET_DELTA + 4]
                .copy_from_slice(&(5i32).to_be_bytes());
        });
        assert!(parse_and_validate_record_batch(bad_delta, 1024 * 1024).is_err());
    }
}

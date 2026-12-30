// -----------------------------------------------------------------------------
// Versioned binary value codecs (CODEC_VERSION = 1)
// -----------------------------------------------------------------------------

use broker_core::errors::BrokerError;
use broker_core::record_batch::MqttRecordMetadata;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use common::types::StreamId;
use uuid::Uuid;

use crate::retained::RetainedIntent;
use crate::store::{DurableSub, InflightIn, InflightStep, MAX_TOPIC_BYTES, Qos2Stage};

use super::{CODEC_VERSION, INFLIGHT_CHUNK_BYTES, MAX_INFLIGHT_CHUNKS, check_size, corrupt};

fn take_uuid(src: &mut Bytes) -> Option<Uuid> {
    let id = Uuid::from_u128(src.try_get_u128().ok()?);
    (!id.is_nil()).then_some(id)
}

fn take_opt_u64(src: &mut Bytes) -> Option<Option<u64>> {
    match src.try_get_u8().ok()? {
        0 => Some(None),
        1 => Some(Some(src.try_get_u64().ok()?)),
        _ => None,
    }
}

fn put_opt_u64(buf: &mut BytesMut, val: Option<u64>) {
    match val {
        None => buf.put_u8(0),
        Some(v) => {
            buf.put_u8(1);
            buf.put_u64(v);
        }
    }
}

/// Will attachment summary stored inside [`SessionRoot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachedWill {
    pub will_id: Uuid,
    pub delay_secs: u32,
    pub closed_at_ms: Option<u64>,
    pub due_at_ms: Option<u64>,
}

/// Authoritative per-ClientID session root stored at RowKey `b"s"` in `NS_SESSION = 4`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRoot {
    pub generation: Uuid,
    pub session_epoch: u64,
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
    pub connected: bool,
    pub expiry_secs: u32,
    pub disconnected_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub active_will: Option<AttachedWill>,
}

impl SessionRoot {
    pub fn validate(&self) -> Result<(), BrokerError> {
        if self.generation.is_nil() || self.session_epoch == 0 {
            return Err(corrupt("invalid SessionRoot generation or epoch"));
        }
        if self.connected {
            if self.disconnected_at_ms != 0 || self.expires_at_ms.is_some() {
                return Err(corrupt("connected SessionRoot carries disconnect/expiry"));
            }
            if let Some(w) = &self.active_will
                && (w.will_id.is_nil() || w.closed_at_ms.is_some() || w.due_at_ms.is_some())
            {
                return Err(corrupt("connected SessionRoot carries closed/due Will"));
            }
        } else if let Some(w) = &self.active_will
            && (w.will_id.is_nil()
                || w.closed_at_ms != Some(self.disconnected_at_ms)
                || w.due_at_ms.is_none())
        {
            return Err(corrupt("disconnected SessionRoot Will invariant violated"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        self.validate()?;
        let cap = if self.active_will.is_some() { 109 } else { 72 };
        let mut buf = BytesMut::with_capacity(cap);
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(self.generation.as_bytes());
        buf.put_u64(self.session_epoch);
        buf.put_i32(self.broker_id);
        buf.put_u64(self.incarnation_id);
        buf.put_u64(self.conn_id);
        buf.put_u8(u8::from(self.connected));
        buf.put_u32(self.expiry_secs);
        buf.put_u64(self.disconnected_at_ms);
        put_opt_u64(&mut buf, self.expires_at_ms);
        match &self.active_will {
            None => buf.put_u8(0),
            Some(w) => {
                buf.put_u8(1);
                buf.put_slice(w.will_id.as_bytes());
                buf.put_u32(w.delay_secs);
                put_opt_u64(&mut buf, w.closed_at_ms);
                put_opt_u64(&mut buf, w.due_at_ms);
            }
        }
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let generation = take_uuid(&mut src)?;
            let session_epoch = src.try_get_u64().ok()?;
            let broker_id = src.try_get_i32().ok()?;
            let incarnation_id = src.try_get_u64().ok()?;
            let conn_id = src.try_get_u64().ok()?;
            let connected = match src.try_get_u8().ok()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let expiry_secs = src.try_get_u32().ok()?;
            let disconnected_at_ms = src.try_get_u64().ok()?;
            let expires_at_ms = take_opt_u64(&mut src)?;
            let active_will = match src.try_get_u8().ok()? {
                0 => None,
                1 => Some(AttachedWill {
                    will_id: take_uuid(&mut src)?,
                    delay_secs: src.try_get_u32().ok()?,
                    closed_at_ms: take_opt_u64(&mut src)?,
                    due_at_ms: take_opt_u64(&mut src)?,
                }),
                _ => return None,
            };
            if !src.is_empty() {
                return None;
            }
            Some(Self {
                generation,
                session_epoch,
                broker_id,
                incarnation_id,
                conn_id,
                connected,
                expiry_secs,
                disconnected_at_ms,
                expires_at_ms,
                active_will,
            })
        };
        let root = decode_inner().ok_or_else(|| corrupt("malformed SessionRoot KV record"))?;
        root.validate()?;
        Ok(root)
    }
}

/// Authoritative Will lifecycle decision stored at RowKey `b"w" || will_id` in `NS_SESSION = 4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WillDecision {
    Armed {
        generation: Uuid,
        session_epoch: u64,
        delay_secs: u32,
    },
    Waiting {
        generation: Uuid,
        session_epoch: u64,
        delay_secs: u32,
        closed_at_ms: u64,
        due_at_ms: u64,
    },
    Ready {
        generation: Uuid,
        session_epoch: u64,
        closed_at_ms: u64,
        due_at_ms: u64,
    },
    Cancelled {
        generation: Uuid,
        session_epoch: u64,
    },
    Aborted {
        aborted_at_ms: u64,
    },
}

impl WillDecision {
    pub fn encode(&self, will_id: Uuid) -> Result<Bytes, BrokerError> {
        if will_id.is_nil() {
            return Err(corrupt("nil will_id in WillDecision"));
        }
        let mut buf = BytesMut::with_capacity(64);
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(will_id.as_bytes());
        match *self {
            Self::Armed {
                generation,
                session_epoch,
                delay_secs,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Armed WillDecision"));
                }
                buf.put_u8(1);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
                buf.put_u32(delay_secs);
            }
            Self::Waiting {
                generation,
                session_epoch,
                delay_secs,
                closed_at_ms,
                due_at_ms,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Waiting WillDecision"));
                }
                buf.put_u8(2);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
                buf.put_u32(delay_secs);
                buf.put_u64(closed_at_ms);
                buf.put_u64(due_at_ms);
            }
            Self::Ready {
                generation,
                session_epoch,
                closed_at_ms,
                due_at_ms,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Ready WillDecision"));
                }
                buf.put_u8(3);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
                buf.put_u64(closed_at_ms);
                buf.put_u64(due_at_ms);
            }
            Self::Cancelled {
                generation,
                session_epoch,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Cancelled WillDecision"));
                }
                buf.put_u8(4);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
            }
            Self::Aborted { aborted_at_ms } => {
                buf.put_u8(5);
                buf.put_u64(aborted_at_ms);
            }
        }
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes, expected_will_id: Uuid) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION || take_uuid(&mut src)? != expected_will_id {
                return None;
            }
            let out = match src.try_get_u8().ok()? {
                1 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    let delay_secs = src.try_get_u32().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Armed {
                        generation,
                        session_epoch,
                        delay_secs,
                    }
                }
                2 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    let delay_secs = src.try_get_u32().ok()?;
                    let closed_at_ms = src.try_get_u64().ok()?;
                    let due_at_ms = src.try_get_u64().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Waiting {
                        generation,
                        session_epoch,
                        delay_secs,
                        closed_at_ms,
                        due_at_ms,
                    }
                }
                3 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    let closed_at_ms = src.try_get_u64().ok()?;
                    let due_at_ms = src.try_get_u64().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Ready {
                        generation,
                        session_epoch,
                        closed_at_ms,
                        due_at_ms,
                    }
                }
                4 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Cancelled {
                        generation,
                        session_epoch,
                    }
                }
                5 => Self::Aborted {
                    aborted_at_ms: src.try_get_u64().ok()?,
                },
                _ => return None,
            };
            src.is_empty().then_some(out)
        };
        decode_inner().ok_or_else(|| corrupt("malformed WillDecision KV record"))
    }
}

/// Durable tombstone indicating dead generation `generation` needs bounded child purge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PurgeMarker {
    pub generation: Uuid,
    pub created_at_ms: u64,
}

impl PurgeMarker {
    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        if self.generation.is_nil() {
            return Err(corrupt("nil generation in PurgeMarker"));
        }
        let mut buf = BytesMut::with_capacity(25);
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(self.generation.as_bytes());
        buf.put_u64(self.created_at_ms);
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes, expected_generation: Uuid) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let generation = take_uuid(&mut src)?;
            if generation != expected_generation {
                return None;
            }
            let created_at_ms = src.try_get_u64().ok()?;
            src.is_empty().then_some(Self {
                generation,
                created_at_ms,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed PurgeMarker KV record"))
    }
}

pub fn encode_subscription(sub: &DurableSub) -> Result<Bytes, BrokerError> {
    if sub.max_qos > 2 || sub.retain_handling > 2 {
        return Err(corrupt("invalid DurableSub QoS or retain_handling"));
    }
    let mut buf = BytesMut::with_capacity(22);
    buf.put_u8(CODEC_VERSION);
    buf.put_u8(sub.max_qos);
    let flags = u8::from(sub.no_local) | (u8::from(sub.retain_as_published) << 1);
    buf.put_u8(flags);
    buf.put_u8(sub.retain_handling);
    match sub.sub_id {
        None => buf.put_u8(0),
        Some(id) => {
            buf.put_u8(1);
            buf.put_u32(id);
        }
    }
    buf.put_u64(sub.subscribed_at_ms);
    Ok(buf.freeze())
}

pub fn decode_subscription(mut src: Bytes) -> Result<DurableSub, BrokerError> {
    let mut decode_inner = || -> Option<DurableSub> {
        if src.try_get_u8().ok()? != CODEC_VERSION {
            return None;
        }
        let max_qos = src.try_get_u8().ok()?;
        let flags = src.try_get_u8().ok()?;
        let retain_handling = src.try_get_u8().ok()?;
        if max_qos > 2 || (flags & !0x03) != 0 || retain_handling > 2 {
            return None;
        }
        let sub_id = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(src.try_get_u32().ok()?),
            _ => return None,
        };
        let subscribed_at_ms = src.try_get_u64().ok()?;
        src.is_empty().then_some(DurableSub {
            max_qos,
            no_local: (flags & 0x01) != 0,
            retain_as_published: (flags & 0x02) != 0,
            retain_handling,
            sub_id,
            subscribed_at_ms,
        })
    };
    decode_inner().ok_or_else(|| corrupt("malformed SubscriptionRecord KV record"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorRecord {
    pub ack_offset: u64,
    pub updated_at_ms: u64,
}

impl CursorRecord {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(17);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.ack_offset);
        buf.put_u64(self.updated_at_ms);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let ack_offset = src.try_get_u64().ok()?;
            let updated_at_ms = src.try_get_u64().ok()?;
            src.is_empty().then_some(Self {
                ack_offset,
                updated_at_ms,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed CursorRecord KV record"))
    }
}

pub type FilterFloorRecord = CursorRecord;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InflightPayloadStorage {
    Inline(Bytes),
    Chunked {
        inflight_nonce: Uuid,
        chunk_count: u32,
        total_payload_len: u32,
    },
    StreamRef {
        stream_id: StreamId,
        offset: u64,
        total_payload_len: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightOutManifest {
    pub step: InflightStep,
    pub qos: u8,
    pub retain: bool,
    pub stream_id: Option<StreamId>,
    pub offset: u64,
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub sub_ids: Vec<u32>,
    pub storage: InflightPayloadStorage,
}

impl InflightOutManifest {
    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        if self.qos != 1 && self.qos != 2 {
            return Err(corrupt("invalid InflightOut QoS"));
        }
        let mut buf = BytesMut::with_capacity(64);
        buf.put_u8(CODEC_VERSION);
        buf.put_u8(self.step as u8);
        buf.put_u8(self.qos);
        buf.put_u8(u8::from(self.retain));
        match self.stream_id {
            None => buf.put_u8(0),
            Some(sid) => {
                buf.put_u8(1);
                buf.put_u32(sid.0);
            }
        }
        buf.put_u64(self.offset);
        if self.step == InflightStep::PubrelSent {
            return Ok(buf.freeze());
        }
        check_size(self.topic.len(), MAX_TOPIC_BYTES)?;
        let topic_len =
            u16::try_from(self.topic.len()).map_err(|_| corrupt("inflight topic overflow"))?;
        let encoded_metadata = self.metadata.encode();
        let metadata_len = u32::try_from(encoded_metadata.len())
            .map_err(|_| corrupt("inflight metadata overflow"))?;
        let sub_ids_count =
            u16::try_from(self.sub_ids.len()).map_err(|_| corrupt("inflight sub_ids overflow"))?;
        buf.put_u16(topic_len);
        buf.put_slice(self.topic.as_bytes());
        buf.put_u32(metadata_len);
        buf.put_slice(&encoded_metadata);
        buf.put_u16(sub_ids_count);
        for &sid in &self.sub_ids {
            buf.put_u32(sid);
        }
        match &self.storage {
            InflightPayloadStorage::Inline(payload) => {
                let payload_len = u32::try_from(payload.len())
                    .map_err(|_| corrupt("inflight payload overflow"))?;
                buf.put_u8(0);
                buf.put_u32(payload_len);
                buf.put_slice(payload);
            }
            InflightPayloadStorage::Chunked {
                inflight_nonce,
                chunk_count,
                total_payload_len,
            } => {
                if inflight_nonce.is_nil()
                    || *chunk_count == 0
                    || (*chunk_count as usize) > MAX_INFLIGHT_CHUNKS
                {
                    return Err(corrupt("invalid chunked InflightOut manifest"));
                }
                buf.put_u8(1);
                buf.put_slice(inflight_nonce.as_bytes());
                buf.put_u32(*chunk_count);
                buf.put_u32(*total_payload_len);
            }
            InflightPayloadStorage::StreamRef {
                stream_id,
                offset,
                total_payload_len,
            } => {
                if self.qos != 1 {
                    return Err(corrupt(
                        "StreamRef inflight storage is only valid for QoS 1",
                    ));
                }
                buf.put_u8(2);
                buf.put_u32(stream_id.0);
                buf.put_u64(*offset);
                buf.put_u32(*total_payload_len);
            }
        }
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let step = match src.try_get_u8().ok()? {
                1 => InflightStep::PublishSent,
                2 => InflightStep::PubrelSent,
                _ => return None,
            };
            let qos = src.try_get_u8().ok()?;
            if qos != 1 && qos != 2 {
                return None;
            }
            let retain = match src.try_get_u8().ok()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let stream_id = match src.try_get_u8().ok()? {
                0 => None,
                1 => Some(StreamId(src.try_get_u32().ok()?)),
                _ => return None,
            };
            let offset = src.try_get_u64().ok()?;
            if step == InflightStep::PubrelSent {
                return src.is_empty().then_some(Self {
                    step,
                    qos,
                    retain,
                    stream_id,
                    offset,
                    topic: String::new(),
                    metadata: MqttRecordMetadata::default(),
                    sub_ids: Vec::new(),
                    storage: InflightPayloadStorage::Inline(Bytes::new()),
                });
            }
            let topic_len = src.try_get_u16().ok()? as usize;
            let topic = std::str::from_utf8(src.get(..topic_len)?).ok()?.to_owned();
            src.advance(topic_len);
            let metadata_len = src.try_get_u32().ok()? as usize;
            let raw_metadata = src.get(..metadata_len)?;
            let metadata = MqttRecordMetadata::decode(raw_metadata)?;
            if metadata.encode() != raw_metadata {
                return None;
            }
            src.advance(metadata_len);
            let sub_ids_count = src.try_get_u16().ok()? as usize;
            let mut sub_ids = Vec::with_capacity(sub_ids_count);
            for _ in 0..sub_ids_count {
                sub_ids.push(src.try_get_u32().ok()?);
            }
            let storage = match src.try_get_u8().ok()? {
                0 => {
                    let payload_len = src.try_get_u32().ok()? as usize;
                    if src.len() != payload_len {
                        return None;
                    }
                    InflightPayloadStorage::Inline(src.split_to(payload_len))
                }
                1 => {
                    let inflight_nonce = take_uuid(&mut src)?;
                    let chunk_count = src.try_get_u32().ok()?;
                    let total_payload_len = src.try_get_u32().ok()?;
                    if chunk_count == 0
                        || (chunk_count as usize) > MAX_INFLIGHT_CHUNKS
                        || !src.is_empty()
                    {
                        return None;
                    }
                    InflightPayloadStorage::Chunked {
                        inflight_nonce,
                        chunk_count,
                        total_payload_len,
                    }
                }
                2 => {
                    if qos != 1 {
                        return None;
                    }
                    let stream_id = StreamId(src.try_get_u32().ok()?);
                    let offset = src.try_get_u64().ok()?;
                    let total_payload_len = src.try_get_u32().ok()?;
                    if !src.is_empty() {
                        return None;
                    }
                    InflightPayloadStorage::StreamRef {
                        stream_id,
                        offset,
                        total_payload_len,
                    }
                }
                _ => return None,
            };
            src.is_empty().then_some(Self {
                step,
                qos,
                retain,
                stream_id,
                offset,
                topic,
                metadata,
                sub_ids,
                storage,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed InflightOutManifest KV record"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightChunkRecord {
    pub inflight_nonce: Uuid,
    pub chunk_bytes: Bytes,
}

impl InflightChunkRecord {
    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        if self.inflight_nonce.is_nil() || self.chunk_bytes.len() > INFLIGHT_CHUNK_BYTES {
            return Err(corrupt("invalid InflightChunkRecord"));
        }
        let mut buf = BytesMut::with_capacity(17 + self.chunk_bytes.len());
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(self.inflight_nonce.as_bytes());
        buf.put_slice(&self.chunk_bytes);
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let inflight_nonce = take_uuid(&mut src)?;
            if src.len() > INFLIGHT_CHUNK_BYTES {
                return None;
            }
            Some(Self {
                inflight_nonce,
                chunk_bytes: src,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed InflightChunkRecord KV record"))
    }
}

pub fn encode_qos2_in(marker: &InflightIn) -> Result<Bytes, BrokerError> {
    if marker.session_epoch == 0 {
        return Err(corrupt("zero session_epoch in Qos2InRecord"));
    }
    if let Some(intent) = &marker.retain_intent
        && intent.op_id.is_nil()
    {
        return Err(corrupt("nil retain_intent op_id in Qos2InRecord"));
    }
    let mut buf = BytesMut::with_capacity(55);
    buf.put_u8(CODEC_VERSION);
    buf.put_u32(marker.stream_id.0);
    buf.put_u64(marker.offset);
    buf.put_u64(marker.session_epoch);
    buf.put_u8(marker.stage as u8);
    match &marker.retain_intent {
        None => buf.put_u8(0),
        Some(intent) => {
            buf.put_u8(1);
            buf.put_slice(intent.op_id.as_bytes());
            buf.put_u64(intent.timestamp_ms);
            buf.put_u64(intent.observed_rev);
        }
    }
    Ok(buf.freeze())
}

pub fn decode_qos2_in(mut src: Bytes) -> Result<InflightIn, BrokerError> {
    let mut decode_inner = || -> Option<InflightIn> {
        if src.try_get_u8().ok()? != CODEC_VERSION {
            return None;
        }
        let stream_id = StreamId(src.try_get_u32().ok()?);
        let offset = src.try_get_u64().ok()?;
        let session_epoch = src.try_get_u64().ok()?;
        if session_epoch == 0 {
            return None;
        }
        let stage = match src.try_get_u8().ok()? {
            0 => Qos2Stage::Reserved,
            1 => Qos2Stage::Published,
            2 => Qos2Stage::Completed,
            _ => return None,
        };
        let retain_intent = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(RetainedIntent {
                op_id: take_uuid(&mut src)?,
                timestamp_ms: src.try_get_u64().ok()?,
                observed_rev: src.try_get_u64().ok()?,
            }),
            _ => return None,
        };
        src.is_empty().then_some(InflightIn {
            stream_id,
            offset,
            session_epoch,
            stage,
            retain_intent,
        })
    };
    decode_inner().ok_or_else(|| corrupt("malformed Qos2InRecord KV record"))
}

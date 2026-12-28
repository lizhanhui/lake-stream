//! Value types and versioned binary codecs for `NS_WILL = 3` records.

use broker_core::errors::{BrokerError, InternalSnafu, MessageTooLargeSnafu};
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::validate_concrete_topic;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::retained::{MAX_WAL_FRAME_BYTES, RetainedIntent};
use crate::store::{MAX_CLIENT_ID_BYTES, MAX_TOPIC_BYTES, NewWill};

const VERSION: u8 = 1;
pub(super) const MAX_PROGRESS_BYTES: usize = 1 + 16 + 1 + (1 + 16 + 8) + (1 + 8) + (1 + 16 + 8);

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WillBody {
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub payload: Bytes,
    pub message_expiry_secs: Option<u32>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum WillStep {
    #[default]
    Pending = 0,
    Prepared = 1,
    Routed = 2,
    Done = 3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WillClaim {
    pub token: Uuid,
    pub until_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WillProgress {
    pub step: WillStep,
    pub claim: Option<WillClaim>,
    pub publish_ms: Option<u64>,
    pub retained: Option<RetainedIntent>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WillPair {
    pub(super) will_id: Uuid,
    pub body: WillBody,
    pub progress: WillProgress,
    pub body_revision: u64,
    pub progress_revision: u64,
}

pub(super) fn invalid() -> BrokerError {
    InternalSnafu {
        message: "invalid MQTT Will KV record or transition",
    }
    .build()
}

pub(super) fn check_size(actual_bytes: usize, max_bytes: usize) -> Result<(), BrokerError> {
    if actual_bytes > max_bytes {
        return MessageTooLargeSnafu {
            actual_bytes,
            max_bytes,
        }
        .fail();
    }
    Ok(())
}

pub(super) fn validate_body(
    client: &str,
    topic: &str,
    metadata: &MqttRecordMetadata,
    payload: &Bytes,
) -> Result<(), BrokerError> {
    check_size(client.len(), MAX_CLIENT_ID_BYTES)?;
    check_size(topic.len(), MAX_TOPIC_BYTES)?;
    check_size(payload.len(), u16::MAX.into())?;
    if client.is_empty()
        || client.contains('\0')
        || metadata.publisher_client_id.as_deref() != Some(client)
        || metadata.qos > 2
        || metadata.expiry_at_ms.is_some()
        || metadata.payload_format_indicator.is_some_and(|pfi| pfi > 1)
        || validate_concrete_topic(topic).is_err()
        || metadata
            .response_topic
            .as_ref()
            .is_some_and(|t| validate_concrete_topic(t).is_err())
    {
        return Err(invalid());
    }
    // MqttRecordMetadata::encode would silently truncate these u16 fields.
    for len in [
        metadata.user_properties.len(),
        metadata.response_topic.as_ref().map_or(0, String::len),
        metadata.content_type.as_ref().map_or(0, String::len),
        metadata.correlation_data.as_ref().map_or(0, Bytes::len),
    ] {
        check_size(len, u16::MAX.into())?;
    }
    let mut property_bytes = 0;
    for (key, value) in &metadata.user_properties {
        check_size(key.len().max(value.len()), u16::MAX.into())?;
        property_bytes += 4 + key.len() + value.len();
        check_size(property_bytes, MAX_WAL_FRAME_BYTES)?;
    }
    Ok(())
}

fn header(id: Uuid, capacity: usize) -> BytesMut {
    let mut buf = BytesMut::with_capacity(capacity);
    buf.put_u8(VERSION);
    buf.put_slice(id.as_bytes());
    buf
}

pub(super) fn encode_body(id: Uuid, will: &NewWill, encoded_metadata: &Bytes) -> Bytes {
    let mut buf = header(
        id,
        30 + will.topic.len() + encoded_metadata.len() + will.payload.len(),
    );
    buf.put_u8(will.message_expiry_secs.is_some().into());
    if let Some(interval) = will.message_expiry_secs {
        buf.put_u32(interval);
    }
    buf.put_u16(will.topic.len() as u16);
    buf.put_slice(will.topic.as_bytes());
    buf.put_u32(encoded_metadata.len() as u32);
    buf.put_slice(encoded_metadata);
    buf.put_u16(will.payload.len() as u16);
    buf.put_slice(&will.payload);
    buf.freeze()
}

fn take_uuid(src: &mut Bytes) -> Option<Uuid> {
    let id = Uuid::from_u128(src.try_get_u128().ok()?);
    (!id.is_nil()).then_some(id)
}

pub(super) fn decode_body(mut src: Bytes, id: Uuid, client: &str) -> Option<WillBody> {
    if src.len() > MAX_WAL_FRAME_BYTES
        || src.try_get_u8().ok()? != VERSION
        || take_uuid(&mut src)? != id
    {
        return None;
    }
    let message_expiry_secs = match src.try_get_u8().ok()? {
        0 => None,
        1 => Some(src.try_get_u32().ok()?),
        _ => return None,
    };
    let len = src.try_get_u16().ok()? as usize;
    let topic = std::str::from_utf8(src.get(..len)?).ok()?.to_owned();
    src.advance(len);
    let len = src.try_get_u32().ok()? as usize;
    let raw = src.get(..len)?;
    let metadata = MqttRecordMetadata::decode(raw)?;
    // The shared decoder tolerates older versions and trailing bytes. A Will
    // must round-trip exactly so retries cannot change the published properties.
    if metadata.encode() != raw {
        return None;
    }
    src.advance(len);
    if src.try_get_u16().ok()? as usize != src.len() {
        return None;
    }
    validate_body(client, &topic, &metadata, &src).ok()?;
    Some(WillBody {
        topic,
        metadata,
        payload: src,
        message_expiry_secs,
    })
}

impl WillProgress {
    pub(super) fn valid(&self, retain: bool) -> bool {
        if self
            .claim
            .is_some_and(|c| c.token.is_nil() || c.until_ms == 0)
        {
            return false;
        }
        if self.step == WillStep::Pending {
            return self.publish_ms.is_none() && self.retained.is_none();
        }
        self.claim.is_none() == (self.step == WillStep::Done)
            && self.publish_ms.is_some()
            && self.retained.is_some() == retain
            && self.retained.is_none_or(|intent| {
                !intent.op_id.is_nil() && Some(intent.timestamp_ms) == self.publish_ms
            })
    }

    pub(super) fn can_advance_to(self, next: Self) -> bool {
        if self.step == WillStep::Done {
            return false;
        }
        if self.step == next.step {
            // Acquisition, renewal or reclamation. The dispatcher checks the
            // lease against database time; reclaim must preserve checkpoints.
            return next.claim.is_some()
                && self.publish_ms == next.publish_ms
                && self.retained == next.retained;
        }
        let Some(owner) = self.claim else {
            return false;
        };
        if next.claim.is_some_and(|c| c.token != owner.token) {
            return false;
        }
        match (self.step, next.step) {
            (WillStep::Pending, WillStep::Prepared) => true,
            (WillStep::Prepared, WillStep::Routed) | (WillStep::Routed, WillStep::Done) => {
                self.publish_ms == next.publish_ms && self.retained == next.retained
            }
            _ => false,
        }
    }

    pub(super) fn encode(self, id: Uuid) -> Bytes {
        let mut buf = header(id, MAX_PROGRESS_BYTES);
        buf.put_u8(self.step as u8);
        buf.put_u8(self.claim.is_some().into());
        if let Some(claim) = self.claim {
            buf.put_slice(claim.token.as_bytes());
            buf.put_u64(claim.until_ms);
        }
        buf.put_u8(self.publish_ms.is_some().into());
        if let Some(ms) = self.publish_ms {
            buf.put_u64(ms);
        }
        buf.put_u8(self.retained.is_some().into());
        if let Some(intent) = self.retained {
            buf.put_slice(intent.op_id.as_bytes());
            buf.put_u64(intent.observed_rev);
        }
        buf.freeze()
    }

    pub(super) fn decode(mut src: Bytes, id: Uuid, retain: bool) -> Option<Self> {
        if src.try_get_u8().ok()? != VERSION || take_uuid(&mut src)? != id {
            return None;
        }
        let step = match src.try_get_u8().ok()? {
            0 => WillStep::Pending,
            1 => WillStep::Prepared,
            2 => WillStep::Routed,
            3 => WillStep::Done,
            _ => return None,
        };
        let claim = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(WillClaim {
                token: take_uuid(&mut src)?,
                until_ms: src.try_get_u64().ok()?,
            }),
            _ => return None,
        };
        let publish_ms = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(src.try_get_u64().ok()?),
            _ => return None,
        };
        let retained = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(RetainedIntent {
                op_id: take_uuid(&mut src)?,
                observed_rev: src.try_get_u64().ok()?,
                timestamp_ms: publish_ms?,
            }),
            _ => return None,
        };
        let progress = Self {
            step,
            claim,
            publish_ms,
            retained,
        };
        (src.is_empty() && progress.valid(retain)).then_some(progress)
    }
}

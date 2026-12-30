//! Compact outbound MQTT delivery envelope (`SessionDelivery`) and reference-counted
//! immutable publication payload (`SharedPublication`).

use std::num::NonZeroU32;
use std::sync::Arc;

use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;

use crate::codec::QoS;

/// Shared immutable payload and metadata for an outbound MQTT publication,
/// reference-counted across all local subscribers receiving the same message.
#[derive(Debug, Clone)]
pub struct SharedPublication {
    pub topic: String,
    pub payload: Bytes,
    pub meta: MqttRecordMetadata,
    pub stream_origin: Option<(StreamId, u64)>,
    pub share_group: Option<(String, String)>,
    pub publisher_client_id: Option<String>,
    /// Optional pre-encoded MQTT v5 QoS 0 `PUBLISH` frame shared zero-copy across
    /// high-fanout local subscribers (used when `retain == false`, `!has_sub_ids()`,
    /// and no outbound topic alias applies).
    pub preencoded_v5_qos0: Option<Bytes>,
}

/// Compact outbound delivery envelope pushed to one local `SessionActor`.
///
/// Kept at 24 bytes on 64-bit targets so each 32-slot Tokio MPSC `Block` stays under 1 KiB.
#[derive(Debug, Clone)]
pub struct SessionDelivery {
    pub publication: Arc<SharedPublication>,
    // Thin-pointer box (8 B with Option niche vs. 24 B inline Vec or 16 B Box<[u32]>)
    // keeps `SessionDelivery` at 24 B and only allocates when >= 2 subscription IDs match.
    #[allow(clippy::box_collection)]
    extra_sub_ids: Option<Box<Vec<u32>>>,
    first_sub_id: Option<NonZeroU32>,
    pub granted_qos: QoS,
    pub retain_as_published: bool,
}

impl SessionDelivery {
    pub fn from_sub_id(
        publication: Arc<SharedPublication>,
        granted_qos: QoS,
        retain_as_published: bool,
        sub_id: Option<u32>,
    ) -> Self {
        let (first_sub_id, extra_sub_ids) = match sub_id {
            None => (None, None),
            Some(id) => match NonZeroU32::new(id) {
                Some(nz) => (Some(nz), None),
                None => (None, Some(Box::new(vec![id]))),
            },
        };
        Self {
            publication,
            extra_sub_ids,
            first_sub_id,
            granted_qos,
            retain_as_published,
        }
    }

    pub fn from_sub_ids(
        publication: Arc<SharedPublication>,
        granted_qos: QoS,
        retain_as_published: bool,
        sub_ids: Vec<u32>,
    ) -> Self {
        let (first_sub_id, extra_sub_ids) = match sub_ids.as_slice() {
            [] => (None, None),
            [single] => match NonZeroU32::new(*single) {
                Some(nz) => (Some(nz), None),
                None => (None, Some(Box::new(sub_ids))),
            },
            _ => (None, Some(Box::new(sub_ids))),
        };
        Self {
            publication,
            extra_sub_ids,
            first_sub_id,
            granted_qos,
            retain_as_published,
        }
    }

    #[inline]
    pub fn has_sub_ids(&self) -> bool {
        self.first_sub_id.is_some() || self.extra_sub_ids.is_some()
    }

    pub fn sub_ids_vec(&self) -> Vec<u32> {
        if let Some(ref extra) = self.extra_sub_ids {
            (**extra).clone()
        } else if let Some(id) = self.first_sub_id {
            vec![id.get()]
        } else {
            Vec::new()
        }
    }

    pub fn take_sub_ids(&mut self) -> Vec<u32> {
        if let Some(extra) = self.extra_sub_ids.take() {
            *extra
        } else if let Some(id) = self.first_sub_id.take() {
            vec![id.get()]
        } else {
            Vec::new()
        }
    }
}

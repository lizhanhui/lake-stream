//! Wire framing and binary codec for [`MeshMsg`].

use bytes::{BufMut, Bytes, BytesMut};
use common::types::StreamId;

use crate::record_batch::MqttRecordMetadata;

const TAG_SUB_ROUTE_DELTA: u8 = 0x01;
const TAG_SUB_ROUTE_DIGEST: u8 = 0x02;
const TAG_DIRECT_PUBLISH: u8 = 0x03;
const TAG_STREAM_ADVANCE: u8 = 0x04;
const TAG_KICK_SESSION: u8 = 0x05;
const TAG_ATG_ADVANCE: u8 = 0x06;
const TAG_BINDING_INVALIDATE: u8 = 0x07;
const TAG_SHARED_ROUTE_UPDATE: u8 = 0x09;
const TAG_SHARED_DELIVER: u8 = 0x0A;
const TAG_SUB_ROUTE_SNAPSHOT_REQ: u8 = 0x0B;
const TAG_SUB_ROUTE_SNAPSHOT: u8 = 0x0C;
const TAG_PARTITION_HWM_ADVANCE: u8 = 0x0D;
// 0x0E and 0x0F are reserved by `crate::sqs_peer` (`TAG_SQS_RPC_REQ` / `TAG_SQS_RPC_RESP`).
const TAG_ROUTE_PROOF_REQ: u8 = 0x10;
const TAG_ROUTE_PROOF: u8 = 0x11;
const TAG_ROUTE_NEEDS_RESYNC: u8 = 0x12;
const TAG_ROUTE_REPAIR_ACK: u8 = 0x13;
const TAG_SUB_ROUTE_SNAPSHOT_CHUNK: u8 = 0x14;

/// One shared-subscription weight entry carried inside chunked mesh route snapshots.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharedRouteWeight {
    pub share_group: String,
    pub filter: String,
    pub local_members: u32,
}

/// Typed peer-to-peer message exchanged over [`super::BrokerMesh`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeshMsg {
    SubRouteDelta {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
    SubRouteDigest {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        crc32: u32,
    },
    SubRouteSnapshotRequest {
        requester_broker_id: i32,
        target_broker_id: i32,
        target_incarnation_id: u64,
    },
    SubRouteSnapshot {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        filters: Vec<String>,
    },
    DirectPublish {
        topic: String,
        payload: Bytes,
        meta: MqttRecordMetadata,
    },
    StreamAdvance {
        stream_id: StreamId,
        routing_topic: String,
        base_offset: u64,
        next_offset: u64,
        inline_batch: Option<Bytes>,
    },
    KickSession {
        client_id: String,
        target_incarnation_id: u64,
        target_conn_id: u64,
        new_kv_revision: u64,
        reason_code: u8,
    },
    AtgAdvance {
        min_epoch: u64,
    },
    BindingInvalidate,
    SharedRouteUpdate {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        share_group: String,
        filter: String,
        local_members: u32,
    },
    /// Request a fresh nonce-bound `(route_seq, crc32)` proof from a live MQTT owner.
    RouteProofRequest {
        requester_broker_id: i32,
        target_broker_id: i32,
        target_incarnation_id: u64,
        nonce: u64,
    },
    /// Fresh owner-sampled `(route_seq, crc32)` proof echoing `nonce` and exact incarnation.
    RouteProof {
        broker_id: i32,
        incarnation_id: u64,
        nonce: u64,
        seq: u64,
        crc32: u32,
    },
    /// Control-path resync notice emitted by an owner whose per-peer sequenced FIFO overflowed or reconnected.
    RouteNeedsResync {
        broker_id: i32,
        incarnation_id: u64,
        highest_seq: u64,
    },
    /// Receiver acknowledgement of an installed complete route sequence for `(target_broker_id, target_incarnation_id)`.
    RouteRepairAck {
        requester_broker_id: i32,
        target_broker_id: i32,
        target_incarnation_id: u64,
        applied_seq: u64,
    },
    /// Chunked owner route snapshot covering both ordinary filters and shared weights below `MAX_MESH_FRAME_BYTES`.
    SubRouteSnapshotChunk {
        broker_id: i32,
        incarnation_id: u64,
        snapshot_id: u64,
        seq: u64,
        ordinal: u32,
        total_chunks: u32,
        crc32: u32,
        filters: Vec<String>,
        shared: Vec<SharedRouteWeight>,
    },
    SharedDeliver {
        share_group: String,
        filter: String,
        topic: String,
        payload: Bytes,
        meta: MqttRecordMetadata,
        stream_origin: Option<(StreamId, u64)>,
    },
    /// Lightweight cross-broker wakeup for long-polling Kafka `Fetch` consumers (`< 1 ms`).
    PartitionHwmAdvance {
        stream_id: StreamId,
        new_hwm: u64,
    },
}

impl MeshMsg {
    /// Returns `true` if this message should travel over the dedicated control channel rather
    /// than the bulk data shards.
    #[inline]
    pub fn is_control(&self) -> bool {
        !matches!(
            self,
            MeshMsg::DirectPublish { .. }
                | MeshMsg::StreamAdvance { .. }
                | MeshMsg::SharedDeliver { .. }
                | MeshMsg::PartitionHwmAdvance { .. }
        )
    }

    /// Encode a framed wire message: `[frame_len: u32 BE][msg_type: u8][flags: u8][body...]`.
    pub fn encode_framed(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(64);
        buf.put_u32(0); // placeholder frame_len
        match self {
            MeshMsg::SubRouteDelta {
                broker_id,
                incarnation_id,
                seq,
                added,
                removed,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_DELTA);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                put_string_vec(&mut buf, added);
                put_string_vec(&mut buf, removed);
            }
            MeshMsg::SubRouteDigest {
                broker_id,
                incarnation_id,
                seq,
                crc32,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_DIGEST);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                buf.put_u32(*crc32);
            }
            MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id,
                target_broker_id,
                target_incarnation_id,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_SNAPSHOT_REQ);
                buf.put_u8(0);
                buf.put_i32(*requester_broker_id);
                buf.put_i32(*target_broker_id);
                buf.put_u64(*target_incarnation_id);
            }
            MeshMsg::SubRouteSnapshot {
                broker_id,
                incarnation_id,
                seq,
                filters,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_SNAPSHOT);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                put_string_vec(&mut buf, filters);
            }
            MeshMsg::DirectPublish {
                topic,
                payload,
                meta,
            } => {
                buf.put_u8(TAG_DIRECT_PUBLISH);
                buf.put_u8(0);
                put_str_u16(&mut buf, topic);
                put_bytes_u32(&mut buf, payload);
                let meta_bytes = meta.encode();
                put_bytes_u32(&mut buf, &meta_bytes);
            }
            MeshMsg::StreamAdvance {
                stream_id,
                routing_topic,
                base_offset,
                next_offset,
                inline_batch,
            } => {
                buf.put_u8(TAG_STREAM_ADVANCE);
                buf.put_u8(u8::from(inline_batch.is_some()));
                buf.put_u32(stream_id.0);
                put_str_u16(&mut buf, routing_topic);
                buf.put_u64(*base_offset);
                buf.put_u64(*next_offset);
                if let Some(batch) = inline_batch {
                    put_bytes_u32(&mut buf, batch);
                }
            }
            MeshMsg::KickSession {
                client_id,
                target_incarnation_id,
                target_conn_id,
                new_kv_revision,
                reason_code,
            } => {
                buf.put_u8(TAG_KICK_SESSION);
                buf.put_u8(*reason_code);
                put_str_u16(&mut buf, client_id);
                buf.put_u64(*target_incarnation_id);
                buf.put_u64(*target_conn_id);
                buf.put_u64(*new_kv_revision);
            }
            MeshMsg::AtgAdvance { min_epoch } => {
                buf.put_u8(TAG_ATG_ADVANCE);
                buf.put_u8(0);
                buf.put_u64(*min_epoch);
            }
            MeshMsg::BindingInvalidate => {
                buf.put_u8(TAG_BINDING_INVALIDATE);
                buf.put_u8(0);
            }
            MeshMsg::SharedRouteUpdate {
                broker_id,
                incarnation_id,
                seq,
                share_group,
                filter,
                local_members,
            } => {
                buf.put_u8(TAG_SHARED_ROUTE_UPDATE);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                put_str_u16(&mut buf, share_group);
                put_str_u16(&mut buf, filter);
                buf.put_u32(*local_members);
            }
            MeshMsg::RouteProofRequest {
                requester_broker_id,
                target_broker_id,
                target_incarnation_id,
                nonce,
            } => {
                buf.put_u8(TAG_ROUTE_PROOF_REQ);
                buf.put_u8(0);
                buf.put_i32(*requester_broker_id);
                buf.put_i32(*target_broker_id);
                buf.put_u64(*target_incarnation_id);
                buf.put_u64(*nonce);
            }
            MeshMsg::RouteProof {
                broker_id,
                incarnation_id,
                nonce,
                seq,
                crc32,
            } => {
                buf.put_u8(TAG_ROUTE_PROOF);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*nonce);
                buf.put_u64(*seq);
                buf.put_u32(*crc32);
            }
            MeshMsg::RouteNeedsResync {
                broker_id,
                incarnation_id,
                highest_seq,
            } => {
                buf.put_u8(TAG_ROUTE_NEEDS_RESYNC);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*highest_seq);
            }
            MeshMsg::RouteRepairAck {
                requester_broker_id,
                target_broker_id,
                target_incarnation_id,
                applied_seq,
            } => {
                buf.put_u8(TAG_ROUTE_REPAIR_ACK);
                buf.put_u8(0);
                buf.put_i32(*requester_broker_id);
                buf.put_i32(*target_broker_id);
                buf.put_u64(*target_incarnation_id);
                buf.put_u64(*applied_seq);
            }
            MeshMsg::SubRouteSnapshotChunk {
                broker_id,
                incarnation_id,
                snapshot_id,
                seq,
                ordinal,
                total_chunks,
                crc32,
                filters,
                shared,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_SNAPSHOT_CHUNK);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*snapshot_id);
                buf.put_u64(*seq);
                buf.put_u32(*ordinal);
                buf.put_u32(*total_chunks);
                buf.put_u32(*crc32);
                put_string_vec(&mut buf, filters);
                buf.put_u32(shared.len() as u32);
                for s in shared {
                    put_str_u16(&mut buf, &s.share_group);
                    put_str_u16(&mut buf, &s.filter);
                    buf.put_u32(s.local_members);
                }
            }
            MeshMsg::SharedDeliver {
                share_group,
                filter,
                topic,
                payload,
                meta,
                stream_origin,
            } => {
                buf.put_u8(TAG_SHARED_DELIVER);
                buf.put_u8(u8::from(stream_origin.is_some()));
                put_str_u16(&mut buf, share_group);
                put_str_u16(&mut buf, filter);
                put_str_u16(&mut buf, topic);
                put_bytes_u32(&mut buf, payload);
                let meta_bytes = meta.encode();
                put_bytes_u32(&mut buf, &meta_bytes);
                if let Some((sid, off)) = stream_origin {
                    buf.put_u32(sid.0);
                    buf.put_u64(*off);
                }
            }
            MeshMsg::PartitionHwmAdvance { stream_id, new_hwm } => {
                buf.put_u8(TAG_PARTITION_HWM_ADVANCE);
                buf.put_u8(0);
                buf.put_u32(stream_id.0);
                buf.put_u64(*new_hwm);
            }
        }
        let body_len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&body_len.to_be_bytes());
        buf.freeze()
    }

    /// Decode a frame body (excluding the leading 4-byte `frame_len`).
    pub fn decode_body(mut src: &[u8]) -> Option<Self> {
        if src.len() < 2 {
            return None;
        }
        let tag = src[0];
        let flags = src[1];
        src = &src[2..];
        match tag {
            TAG_SUB_ROUTE_DELTA => {
                let broker_id = take_i32(&mut src)?;
                let incarnation_id = take_u64(&mut src)?;
                let seq = take_u64(&mut src)?;
                let added = take_string_vec(&mut src)?;
                let removed = take_string_vec(&mut src)?;
                Some(MeshMsg::SubRouteDelta {
                    broker_id,
                    incarnation_id,
                    seq,
                    added,
                    removed,
                })
            }
            TAG_SUB_ROUTE_DIGEST => Some(MeshMsg::SubRouteDigest {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                seq: take_u64(&mut src)?,
                crc32: take_u32(&mut src)?,
            }),
            TAG_SUB_ROUTE_SNAPSHOT_REQ => Some(MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id: take_i32(&mut src)?,
                target_broker_id: take_i32(&mut src)?,
                target_incarnation_id: take_u64(&mut src)?,
            }),
            TAG_SUB_ROUTE_SNAPSHOT => Some(MeshMsg::SubRouteSnapshot {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                seq: take_u64(&mut src)?,
                filters: take_string_vec(&mut src)?,
            }),
            TAG_DIRECT_PUBLISH => {
                let topic = take_str_u16(&mut src)?;
                let payload = take_bytes_u32(&mut src)?;
                let meta_raw = take_bytes_u32(&mut src)?;
                let meta = MqttRecordMetadata::decode(&meta_raw)?;
                Some(MeshMsg::DirectPublish {
                    topic,
                    payload,
                    meta,
                })
            }
            TAG_STREAM_ADVANCE => {
                let stream_id = StreamId(take_u32(&mut src)?);
                let routing_topic = take_str_u16(&mut src)?;
                let base_offset = take_u64(&mut src)?;
                let next_offset = take_u64(&mut src)?;
                let inline_batch = if flags != 0 {
                    Some(take_bytes_u32(&mut src)?)
                } else {
                    None
                };
                Some(MeshMsg::StreamAdvance {
                    stream_id,
                    routing_topic,
                    base_offset,
                    next_offset,
                    inline_batch,
                })
            }
            TAG_KICK_SESSION => Some(MeshMsg::KickSession {
                client_id: take_str_u16(&mut src)?,
                target_incarnation_id: take_u64(&mut src)?,
                target_conn_id: take_u64(&mut src)?,
                new_kv_revision: take_u64(&mut src)?,
                reason_code: flags,
            }),
            TAG_ATG_ADVANCE => Some(MeshMsg::AtgAdvance {
                min_epoch: take_u64(&mut src)?,
            }),
            TAG_BINDING_INVALIDATE => Some(MeshMsg::BindingInvalidate),
            TAG_SHARED_ROUTE_UPDATE => Some(MeshMsg::SharedRouteUpdate {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                seq: take_u64(&mut src)?,
                share_group: take_str_u16(&mut src)?,
                filter: take_str_u16(&mut src)?,
                local_members: take_u32(&mut src)?,
            }),
            TAG_ROUTE_PROOF_REQ => Some(MeshMsg::RouteProofRequest {
                requester_broker_id: take_i32(&mut src)?,
                target_broker_id: take_i32(&mut src)?,
                target_incarnation_id: take_u64(&mut src)?,
                nonce: take_u64(&mut src)?,
            }),
            TAG_ROUTE_PROOF => Some(MeshMsg::RouteProof {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                nonce: take_u64(&mut src)?,
                seq: take_u64(&mut src)?,
                crc32: take_u32(&mut src)?,
            }),
            TAG_ROUTE_NEEDS_RESYNC => Some(MeshMsg::RouteNeedsResync {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                highest_seq: take_u64(&mut src)?,
            }),
            TAG_ROUTE_REPAIR_ACK => Some(MeshMsg::RouteRepairAck {
                requester_broker_id: take_i32(&mut src)?,
                target_broker_id: take_i32(&mut src)?,
                target_incarnation_id: take_u64(&mut src)?,
                applied_seq: take_u64(&mut src)?,
            }),
            TAG_SUB_ROUTE_SNAPSHOT_CHUNK => {
                let broker_id = take_i32(&mut src)?;
                let incarnation_id = take_u64(&mut src)?;
                let snapshot_id = take_u64(&mut src)?;
                let seq = take_u64(&mut src)?;
                let ordinal = take_u32(&mut src)?;
                let total_chunks = take_u32(&mut src)?;
                let crc32 = take_u32(&mut src)?;
                let filters = take_string_vec(&mut src)?;
                let shared_len = take_u32(&mut src)? as usize;
                let mut shared = Vec::with_capacity(shared_len.min(1024));
                for _ in 0..shared_len {
                    shared.push(SharedRouteWeight {
                        share_group: take_str_u16(&mut src)?,
                        filter: take_str_u16(&mut src)?,
                        local_members: take_u32(&mut src)?,
                    });
                }
                Some(MeshMsg::SubRouteSnapshotChunk {
                    broker_id,
                    incarnation_id,
                    snapshot_id,
                    seq,
                    ordinal,
                    total_chunks,
                    crc32,
                    filters,
                    shared,
                })
            }
            TAG_SHARED_DELIVER => {
                let share_group = take_str_u16(&mut src)?;
                let filter = take_str_u16(&mut src)?;
                let topic = take_str_u16(&mut src)?;
                let payload = take_bytes_u32(&mut src)?;
                let meta_raw = take_bytes_u32(&mut src)?;
                let meta = MqttRecordMetadata::decode(&meta_raw)?;
                let stream_origin = if flags != 0 {
                    let sid = StreamId(take_u32(&mut src)?);
                    let off = take_u64(&mut src)?;
                    Some((sid, off))
                } else {
                    None
                };
                Some(MeshMsg::SharedDeliver {
                    share_group,
                    filter,
                    topic,
                    payload,
                    meta,
                    stream_origin,
                })
            }
            TAG_PARTITION_HWM_ADVANCE => Some(MeshMsg::PartitionHwmAdvance {
                stream_id: StreamId(take_u32(&mut src)?),
                new_hwm: take_u64(&mut src)?,
            }),
            _ => None,
        }
    }
}

pub(super) fn put_str_u16(buf: &mut BytesMut, s: &str) {
    let len = s.len().min(u16::MAX as usize);
    buf.put_u16(len as u16);
    buf.extend_from_slice(&s.as_bytes()[..len]);
}

pub(super) fn put_bytes_u32(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u32(b.len() as u32);
    buf.extend_from_slice(b);
}

pub(super) fn put_string_vec(buf: &mut BytesMut, items: &[String]) {
    buf.put_u32(items.len() as u32);
    for s in items {
        put_str_u16(buf, s);
    }
}

pub(super) fn take_u32(src: &mut &[u8]) -> Option<u32> {
    if src.len() < 4 {
        return None;
    }
    let v = u32::from_be_bytes(src[..4].try_into().ok()?);
    *src = &src[4..];
    Some(v)
}

pub(super) fn take_i32(src: &mut &[u8]) -> Option<i32> {
    take_u32(src).map(|v| v as i32)
}

pub(super) fn take_u64(src: &mut &[u8]) -> Option<u64> {
    if src.len() < 8 {
        return None;
    }
    let v = u64::from_be_bytes(src[..8].try_into().ok()?);
    *src = &src[8..];
    Some(v)
}

pub(super) fn take_str_u16(src: &mut &[u8]) -> Option<String> {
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

pub(super) fn take_bytes_u32(src: &mut &[u8]) -> Option<Bytes> {
    let len = take_u32(src)? as usize;
    if src.len() < len {
        return None;
    }
    let b = Bytes::copy_from_slice(&src[..len]);
    *src = &src[len..];
    Some(b)
}

pub(super) fn take_string_vec(src: &mut &[u8]) -> Option<Vec<String>> {
    let count = take_u32(src)? as usize;
    let mut out = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        out.push(take_str_u16(src)?);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mesh_msg_round_trip_all_variants() {
        let msgs = vec![
            MeshMsg::SubRouteDelta {
                broker_id: 2,
                incarnation_id: 99,
                seq: 7,
                added: vec!["sensors/+/temp".into()],
                removed: vec!["old/#".into()],
            },
            MeshMsg::SubRouteDigest {
                broker_id: 2,
                incarnation_id: 99,
                seq: 7,
                crc32: 0xDEAD_BEEF,
            },
            MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id: 1,
                target_broker_id: 2,
                target_incarnation_id: 99,
            },
            MeshMsg::SubRouteSnapshot {
                broker_id: 2,
                incarnation_id: 99,
                seq: 8,
                filters: vec!["a/#".into(), "b/+".into()],
            },
            MeshMsg::DirectPublish {
                topic: "sensors/f1/temp".into(),
                payload: Bytes::from_static(b"22.5"),
                meta: MqttRecordMetadata {
                    qos: 0,
                    retain: false,
                    publisher_client_id: Some("pub-1".into()),
                    ..Default::default()
                },
            },
            MeshMsg::StreamAdvance {
                stream_id: StreamId(42),
                routing_topic: "devices/v42/cmd".into(),
                base_offset: 100,
                next_offset: 105,
                inline_batch: Some(Bytes::from_static(b"batch")),
            },
            MeshMsg::KickSession {
                client_id: "dev-9".into(),
                target_incarnation_id: 5,
                target_conn_id: u64::MAX,
                new_kv_revision: 42,
                reason_code: 0x8E,
            },
            MeshMsg::AtgAdvance { min_epoch: 12 },
            MeshMsg::BindingInvalidate,
            MeshMsg::SharedRouteUpdate {
                broker_id: 1,
                incarnation_id: 11,
                seq: 9,
                share_group: "workers".into(),
                filter: "jobs/#".into(),
                local_members: 4,
            },
            MeshMsg::RouteProofRequest {
                requester_broker_id: 1,
                target_broker_id: 2,
                target_incarnation_id: 22,
                nonce: 12345,
            },
            MeshMsg::RouteProof {
                broker_id: 2,
                incarnation_id: 22,
                nonce: 12345,
                seq: 17,
                crc32: 0xABCD_1234,
            },
            MeshMsg::RouteNeedsResync {
                broker_id: 2,
                incarnation_id: 22,
                highest_seq: 99,
            },
            MeshMsg::RouteRepairAck {
                requester_broker_id: 1,
                target_broker_id: 2,
                target_incarnation_id: 22,
                applied_seq: 99,
            },
            MeshMsg::SubRouteSnapshotChunk {
                broker_id: 2,
                incarnation_id: 22,
                snapshot_id: 77,
                seq: 17,
                ordinal: 0,
                total_chunks: 1,
                crc32: 0xABCD_1234,
                filters: vec!["a/+".into()],
                shared: vec![SharedRouteWeight {
                    share_group: "g".into(),
                    filter: "b/#".into(),
                    local_members: 3,
                }],
            },
            MeshMsg::SharedDeliver {
                share_group: "workers".into(),
                filter: "jobs/#".into(),
                topic: "jobs/1".into(),
                payload: Bytes::from_static(b"ok"),
                meta: MqttRecordMetadata::default(),
                stream_origin: Some((StreamId(7), 99)),
            },
            MeshMsg::PartitionHwmAdvance {
                stream_id: StreamId(9),
                new_hwm: 420,
            },
        ];

        for msg in msgs {
            let framed = msg.encode_framed();
            let len = u32::from_be_bytes(framed[..4].try_into().unwrap()) as usize;
            assert_eq!(len, framed.len() - 4);
            let decoded = MeshMsg::decode_body(&framed[4..]).expect("decode");
            assert_eq!(decoded, msg);
        }
    }
}

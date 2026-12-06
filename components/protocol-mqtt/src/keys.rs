//! Ordered `KvStore` keyspace layout and compact binary codecs for stateless MQTT state.
//!
//! All keys begin with `/{cluster_id}\0` so multiple clusters can share one TiKV deployment cleanly.

use broker_core::record_batch::MqttRecordMeta;
use bytes::{BufMut, Bytes, BytesMut};
use common::types::StreamId;
use kv_store::chunk::PayloadRef;

/// Cluster-scoped keyspace builder for MQTT Retained, Session, Inflight, and Will records.
#[derive(Debug, Clone)]
pub struct MqttKeyspace {
    prefix: Vec<u8>,
}

impl MqttKeyspace {
    pub fn new(cluster_id: &str) -> Self {
        Self {
            prefix: format!("/{cluster_id}\0").into_bytes(),
        }
    }

    fn key(&self, parts: &[&[u8]]) -> Vec<u8> {
        let len: usize = self.prefix.len() + parts.iter().map(|p| p.len()).sum::<usize>();
        let mut out = Vec::with_capacity(len);
        out.extend_from_slice(&self.prefix);
        for p in parts {
            out.extend_from_slice(p);
        }
        out
    }

    pub fn retained_norm_prefix(&self) -> Vec<u8> {
        self.key(&[b"ret/norm/"])
    }

    pub fn retained_dollar_prefix(&self) -> Vec<u8> {
        self.key(&[b"ret/dollar/"])
    }

    pub fn retained_chunk_prefix(&self) -> Vec<u8> {
        self.key(&[b"ret/chunk/"])
    }

    pub fn retained_key(&self, topic: &str) -> Vec<u8> {
        if topic.starts_with('$') {
            self.key(&[b"ret/dollar/", topic.as_bytes()])
        } else {
            self.key(&[b"ret/norm/", topic.as_bytes()])
        }
    }

    pub fn retained_prefix_for(&self, prefix_topic: &str) -> Vec<u8> {
        if prefix_topic.starts_with('$') {
            self.key(&[b"ret/dollar/", prefix_topic.as_bytes()])
        } else {
            self.key(&[b"ret/norm/", prefix_topic.as_bytes()])
        }
    }

    pub fn will_chunk_prefix(&self) -> Vec<u8> {
        self.key(&[b"will/chunk/"])
    }

    pub fn session_lease(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"sess/lease/", client_id.as_bytes()])
    }

    pub fn session_by_broker_prefix(&self, broker_id: i32, incarnation_id: u64) -> Vec<u8> {
        let b = (broker_id as u32).to_be_bytes();
        let inc = incarnation_id.to_be_bytes();
        self.key(&[b"sess/by_broker/", &b, b"/", &inc, b"/"])
    }

    pub fn session_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        client_id: &str,
    ) -> Vec<u8> {
        let mut k = self.session_by_broker_prefix(broker_id, incarnation_id);
        k.extend_from_slice(client_id.as_bytes());
        k
    }

    pub fn session_sub_prefix(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"sess/sub/", client_id.as_bytes(), b"\0"])
    }

    pub fn session_sub(&self, client_id: &str, filter: &str) -> Vec<u8> {
        let mut k = self.session_sub_prefix(client_id);
        k.extend_from_slice(filter.as_bytes());
        k
    }

    pub fn session_cursor_prefix(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"sess/cur/", client_id.as_bytes(), b"\0"])
    }

    pub fn session_cursor(&self, client_id: &str, stream_id: StreamId) -> Vec<u8> {
        let mut k = self.session_cursor_prefix(client_id);
        k.extend_from_slice(&stream_id.0.to_be_bytes());
        k
    }

    pub fn session_filter_floor_prefix(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"sess/fmin/", client_id.as_bytes(), b"\0"])
    }

    pub fn session_filter_floor(
        &self,
        client_id: &str,
        filter: &str,
        stream_id: StreamId,
    ) -> Vec<u8> {
        let mut k = self.session_filter_floor_prefix(client_id);
        k.extend_from_slice(filter.as_bytes());
        k.push(0);
        k.extend_from_slice(&stream_id.0.to_be_bytes());
        k
    }

    pub fn session_inflight_prefix(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"sess/inflight/", client_id.as_bytes(), b"\0"])
    }

    pub fn session_inflight(&self, client_id: &str, packet_id: u16) -> Vec<u8> {
        let mut k = self.session_inflight_prefix(client_id);
        k.extend_from_slice(&packet_id.to_be_bytes());
        k
    }

    pub fn session_qos2_in_prefix(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"sess/qos2_in/", client_id.as_bytes(), b"\0"])
    }

    pub fn session_qos2_in(&self, client_id: &str, packet_id: u16) -> Vec<u8> {
        let mut k = self.session_qos2_in_prefix(client_id);
        k.extend_from_slice(&packet_id.to_be_bytes());
        k
    }

    pub fn will_data(&self, client_id: &str) -> Vec<u8> {
        self.key(&[b"will/data/", client_id.as_bytes()])
    }

    pub fn will_due_prefix(&self) -> Vec<u8> {
        self.key(&[b"will/due/"])
    }

    pub fn will_due_bound(&self, now_ms: u64) -> Vec<u8> {
        let ts = now_ms.saturating_add(1).to_be_bytes();
        self.key(&[b"will/due/", &ts])
    }

    pub fn will_due(&self, fire_at_ms: u64, client_id: &str) -> Vec<u8> {
        let ts = fire_at_ms.to_be_bytes();
        self.key(&[b"will/due/", &ts, b"/", client_id.as_bytes()])
    }

    pub fn session_exp_prefix(&self) -> Vec<u8> {
        self.key(&[b"sess/exp/"])
    }

    pub fn session_exp_bound(&self, now_ms: u64) -> Vec<u8> {
        let ts = now_ms.saturating_add(1).to_be_bytes();
        self.key(&[b"sess/exp/", &ts])
    }

    pub fn session_exp(&self, expire_at_ms: u64, client_id: &str) -> Vec<u8> {
        let ts = expire_at_ms.to_be_bytes();
        self.key(&[b"sess/exp/", &ts, b"/", client_id.as_bytes()])
    }

    pub fn share_cursor(&self, share_group: &str, filter: &str, stream_id: StreamId) -> Vec<u8> {
        self.key(&[
            b"share/",
            share_group.as_bytes(),
            b"\0",
            filter.as_bytes(),
            b"\0",
            &stream_id.0.to_be_bytes(),
        ])
    }
}

/// Authoritative session ownership & epoch-fencing lease stored at `sess/lease/{client_id}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLease {
    pub session_epoch: u64,
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
    pub connected: bool,
    pub expiry_secs: u32,
    pub disconnected_at_ms: u64,
}

impl SessionLease {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(42);
        buf.put_u8(1);
        buf.put_u64(self.session_epoch);
        buf.put_i32(self.broker_id);
        buf.put_u64(self.incarnation_id);
        buf.put_u64(self.conn_id);
        buf.put_u8(u8::from(self.connected));
        buf.put_u32(self.expiry_secs);
        buf.put_u64(self.disconnected_at_ms);
        buf.freeze()
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < 42 || src[0] != 1 {
            return None;
        }
        Some(Self {
            session_epoch: u64::from_be_bytes(src[1..9].try_into().ok()?),
            broker_id: i32::from_be_bytes(src[9..13].try_into().ok()?),
            incarnation_id: u64::from_be_bytes(src[13..21].try_into().ok()?),
            conn_id: u64::from_be_bytes(src[21..29].try_into().ok()?),
            connected: src[29] != 0,
            expiry_secs: u32::from_be_bytes(src[30..34].try_into().ok()?),
            disconnected_at_ms: u64::from_be_bytes(src[34..42].try_into().ok()?),
        })
    }
}

/// Durable subscription record stored at `sess/sub/{client_id}\0{filter}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableSub {
    pub max_qos: u8,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
    pub sub_id: Option<u32>,
    /// Server timestamp (ms) when this filter was subscribed, preventing a newly added filter
    /// on a shared ATG stream from replaying historical records predating the subscription.
    pub subscribed_at_ms: u64,
}

impl DurableSub {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(16);
        buf.put_u8(2);
        let mut flags = self.max_qos & 0x03;
        if self.no_local {
            flags |= 1 << 2;
        }
        if self.retain_as_published {
            flags |= 1 << 3;
        }
        flags |= (self.retain_handling & 0x03) << 4;
        if self.sub_id.is_some() {
            flags |= 1 << 6;
        }
        buf.put_u8(flags);
        if let Some(id) = self.sub_id {
            buf.put_u32(id);
        }
        buf.put_u64(self.subscribed_at_ms);
        buf.freeze()
    }

    pub fn decode(mut src: &[u8]) -> Option<Self> {
        if src.len() < 2 || (src[0] != 1 && src[0] != 2) {
            return None;
        }
        let version = src[0];
        let flags = src[1];
        src = &src[2..];
        let sub_id = if (flags & (1 << 6)) != 0 {
            if src.len() < 4 {
                return None;
            }
            let id = u32::from_be_bytes(src[..4].try_into().ok()?);
            src = &src[4..];
            Some(id)
        } else {
            None
        };
        let subscribed_at_ms = if version >= 2 && src.len() >= 8 {
            u64::from_be_bytes(src[..8].try_into().ok()?)
        } else {
            0
        };
        Some(Self {
            max_qos: flags & 0x03,
            no_local: (flags & (1 << 2)) != 0,
            retain_as_published: (flags & (1 << 3)) != 0,
            retain_handling: (flags >> 4) & 0x03,
            sub_id,
            subscribed_at_ms,
        })
    }
}

/// Persisted per-stream replay cursor stored at `sess/cur/{client_id}\0{stream_id:u32 BE}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorState {
    pub ack_offset: u64,
    pub updated_at_ms: u64,
}

impl CursorState {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(17);
        buf.put_u8(1);
        buf.put_u64(self.ack_offset);
        buf.put_u64(self.updated_at_ms);
        buf.freeze()
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < 17 || src[0] != 1 {
            return None;
        }
        Some(Self {
            ack_offset: u64::from_be_bytes(src[1..9].try_into().ok()?),
            updated_at_ms: u64::from_be_bytes(src[9..17].try_into().ok()?),
        })
    }
}

/// Outbound QoS 1/2 inflight packet step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum InflightStep {
    PublishSent = 1,
    PubrelSent = 2,
}

/// Outbound unacked QoS 1/2 packet record stored at `sess/inflight/{client_id}\0{pkt_id:u16 BE}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightOut {
    pub step: InflightStep,
    pub qos: u8,
    pub retain: bool,
    pub stream_id: Option<StreamId>,
    pub offset: u64,
    pub topic: String,
    pub payload: Bytes,
}

impl InflightOut {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(32 + self.topic.len() + self.payload.len());
        buf.put_u8(1);
        buf.put_u8(self.step as u8);
        buf.put_u8(
            (self.qos & 0x03)
                | (u8::from(self.retain) << 2)
                | (u8::from(self.stream_id.is_some()) << 3),
        );
        buf.put_u32(self.stream_id.map(|s| s.0).unwrap_or(0));
        buf.put_u64(self.offset);
        buf.put_u16(self.topic.len().min(u16::MAX as usize) as u16);
        buf.extend_from_slice(&self.topic.as_bytes()[..self.topic.len().min(u16::MAX as usize)]);
        buf.put_u32(self.payload.len() as u32);
        buf.extend_from_slice(&self.payload);
        buf.freeze()
    }

    pub fn decode(mut src: &[u8]) -> Option<Self> {
        if src.len() < 17 || src[0] != 1 {
            return None;
        }
        let step = match src[1] {
            1 => InflightStep::PublishSent,
            2 => InflightStep::PubrelSent,
            _ => return None,
        };
        let flags = src[2];
        let qos = flags & 0x03;
        let retain = (flags & (1 << 2)) != 0;
        let has_sid = (flags & (1 << 3)) != 0;
        let sid_raw = u32::from_be_bytes(src[3..7].try_into().ok()?);
        let stream_id = has_sid.then_some(StreamId(sid_raw));
        let offset = u64::from_be_bytes(src[7..15].try_into().ok()?);
        let tlen = u16::from_be_bytes(src[15..17].try_into().ok()?) as usize;
        src = &src[17..];
        if src.len() < tlen + 4 {
            return None;
        }
        let topic = std::str::from_utf8(&src[..tlen]).ok()?.to_string();
        src = &src[tlen..];
        let plen = u32::from_be_bytes(src[..4].try_into().ok()?) as usize;
        src = &src[4..];
        if src.len() < plen {
            return None;
        }
        let payload = Bytes::copy_from_slice(&src[..plen]);
        Some(Self {
            step,
            qos,
            retain,
            stream_id,
            offset,
            topic,
            payload,
        })
    }
}

/// Inbound QoS 2 deduplication state stored at `sess/qos2_in/{client_id}\0{pkt_id:u16 BE}`
/// between `PUBREC` and `PUBREL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InflightIn {
    pub stream_id: StreamId,
    pub offset: u64,
    pub session_epoch: u64,
}

impl InflightIn {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(21);
        buf.put_u8(1);
        buf.put_u32(self.stream_id.0);
        buf.put_u64(self.offset);
        buf.put_u64(self.session_epoch);
        buf.freeze()
    }

    pub fn decode(src: &[u8]) -> Option<Self> {
        if src.len() < 21 || src[0] != 1 {
            return None;
        }
        Some(Self {
            stream_id: StreamId(u32::from_be_bytes(src[1..5].try_into().ok()?)),
            offset: u64::from_be_bytes(src[5..13].try_into().ok()?),
            session_epoch: u64::from_be_bytes(src[13..21].try_into().ok()?),
        })
    }
}

/// Retained message metadata stored at `ret/norm/{topic}` or `ret/dollar/{topic}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedMeta {
    pub timestamp_ms: u64,
    pub meta: MqttRecordMeta,
    pub payload_ref: PayloadRef,
}

impl RetainedMeta {
    pub fn encode(&self) -> Bytes {
        let meta_bytes = self.meta.encode();
        let mut buf = BytesMut::with_capacity(16 + meta_bytes.len() + 32);
        buf.put_u8(1);
        buf.put_u64(self.timestamp_ms);
        buf.put_u32(meta_bytes.len() as u32);
        buf.extend_from_slice(&meta_bytes);
        self.payload_ref.encode(&mut buf);
        buf.freeze()
    }

    pub fn decode(mut src: &[u8]) -> Option<Self> {
        if src.len() < 13 || src[0] != 1 {
            return None;
        }
        let timestamp_ms = u64::from_be_bytes(src[1..9].try_into().ok()?);
        let mlen = u32::from_be_bytes(src[9..13].try_into().ok()?) as usize;
        src = &src[13..];
        if src.len() < mlen {
            return None;
        }
        let meta = MqttRecordMeta::decode(&src[..mlen])?;
        src = &src[mlen..];
        let payload_ref = PayloadRef::decode(&mut src).ok()?;
        Some(Self {
            timestamp_ms,
            meta,
            payload_ref,
        })
    }
}

/// Registered Last Will message stored at `will/data/{client_id}`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WillRecord {
    pub session_epoch: u64,
    pub delay_secs: u32,
    pub topic: String,
    pub meta: MqttRecordMeta,
    pub payload_ref: PayloadRef,
}

impl WillRecord {
    pub fn encode(&self) -> Bytes {
        let meta_bytes = self.meta.encode();
        let mut buf = BytesMut::with_capacity(24 + self.topic.len() + meta_bytes.len());
        buf.put_u8(1);
        buf.put_u64(self.session_epoch);
        buf.put_u32(self.delay_secs);
        buf.put_u16(self.topic.len().min(u16::MAX as usize) as u16);
        buf.extend_from_slice(&self.topic.as_bytes()[..self.topic.len().min(u16::MAX as usize)]);
        buf.put_u32(meta_bytes.len() as u32);
        buf.extend_from_slice(&meta_bytes);
        self.payload_ref.encode(&mut buf);
        buf.freeze()
    }

    pub fn decode(mut src: &[u8]) -> Option<Self> {
        if src.len() < 15 || src[0] != 1 {
            return None;
        }
        let session_epoch = u64::from_be_bytes(src[1..9].try_into().ok()?);
        let delay_secs = u32::from_be_bytes(src[9..13].try_into().ok()?);
        let tlen = u16::from_be_bytes(src[13..15].try_into().ok()?) as usize;
        src = &src[15..];
        if src.len() < tlen + 4 {
            return None;
        }
        let topic = std::str::from_utf8(&src[..tlen]).ok()?.to_string();
        src = &src[tlen..];
        let mlen = u32::from_be_bytes(src[..4].try_into().ok()?) as usize;
        src = &src[4..];
        if src.len() < mlen {
            return None;
        }
        let meta = MqttRecordMeta::decode(&src[..mlen])?;
        src = &src[mlen..];
        let payload_ref = PayloadRef::decode(&mut src).ok()?;
        Some(Self {
            session_epoch,
            delay_secs,
            topic,
            meta,
            payload_ref,
        })
    }
}

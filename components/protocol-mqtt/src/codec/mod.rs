//! Zero-copy, bounds-checked MQTT v3.1.1 and v5.0 wire protocol codec and frame reader.

pub mod decode;
pub mod encode;
#[cfg(test)]
mod tests;

use std::fmt;
use std::time::Duration;

use broker_core::record_batch::MqttRecordMeta;
use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::Instant;

/// Negotiated MQTT wire protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ProtocolVersion {
    V311 = 4,
    V5 = 5,
}

impl ProtocolVersion {
    pub fn from_level(level: u8) -> Option<Self> {
        match level {
            4 => Some(Self::V311),
            5 => Some(Self::V5),
            _ => None,
        }
    }
}

/// MQTT Quality of Service level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum QoS {
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
}

impl QoS {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::AtMostOnce),
            1 => Some(Self::AtLeastOnce),
            2 => Some(Self::ExactlyOnce),
            _ => None,
        }
    }

    #[inline]
    pub fn min_qos(self, other: Self) -> Self {
        if (self as u8) <= (other as u8) {
            self
        } else {
            other
        }
    }
}

/// MQTT v5 reason code constants shared across CONNACK, PUBACK/REC/REL/COMP, SUBACK, UNSUBACK, and DISCONNECT.
pub mod reason {
    pub const SUCCESS: u8 = 0x00;
    pub const NORMAL_DISCONNECTION: u8 = 0x00;
    pub const GRANTED_QOS_1: u8 = 0x01;
    pub const GRANTED_QOS_2: u8 = 0x02;
    pub const DISCONNECT_WITH_WILL: u8 = 0x04;
    pub const NO_MATCHING_SUBSCRIBERS: u8 = 0x10;
    pub const NO_SUBSCRIPTION_EXISTED: u8 = 0x11;
    pub const UNSPECIFIED_ERROR: u8 = 0x80;
    pub const MALFORMED_PACKET: u8 = 0x81;
    pub const PROTOCOL_ERROR: u8 = 0x82;
    pub const IMPLEMENTATION_SPECIFIC_ERROR: u8 = 0x83;
    pub const UNSUPPORTED_PROTOCOL_VERSION: u8 = 0x84;
    pub const CLIENT_IDENTIFIER_NOT_VALID: u8 = 0x85;
    pub const NOT_AUTHORIZED: u8 = 0x87;
    pub const KEEP_ALIVE_TIMEOUT: u8 = 0x8D;
    pub const SESSION_TAKEN_OVER: u8 = 0x8E;
    pub const TOPIC_FILTER_INVALID: u8 = 0x8F;
    pub const TOPIC_NAME_INVALID: u8 = 0x90;
    pub const PACKET_IDENTIFIER_IN_USE: u8 = 0x91;
    pub const PACKET_IDENTIFIER_NOT_FOUND: u8 = 0x92;
    pub const RECEIVE_MAXIMUM_EXCEEDED: u8 = 0x93;
    pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
    pub const PACKET_TOO_LARGE: u8 = 0x95;
    pub const SERVER_SHUTTING_DOWN: u8 = 0x8B;
}

/// MQTT v5 property identifiers.
pub mod prop_id {
    pub const PAYLOAD_FORMAT_INDICATOR: u8 = 0x01;
    pub const MESSAGE_EXPIRY_INTERVAL: u8 = 0x02;
    pub const CONTENT_TYPE: u8 = 0x03;
    pub const RESPONSE_TOPIC: u8 = 0x08;
    pub const CORRELATION_DATA: u8 = 0x09;
    pub const SUBSCRIPTION_IDENTIFIER: u8 = 0x0B;
    pub const SESSION_EXPIRY_INTERVAL: u8 = 0x11;
    pub const ASSIGNED_CLIENT_IDENTIFIER: u8 = 0x12;
    pub const SERVER_KEEP_ALIVE: u8 = 0x13;
    pub const AUTHENTICATION_METHOD: u8 = 0x15;
    pub const AUTHENTICATION_DATA: u8 = 0x16;
    pub const REQUEST_PROBLEM_INFORMATION: u8 = 0x17;
    pub const WILL_DELAY_INTERVAL: u8 = 0x18;
    pub const REQUEST_RESPONSE_INFORMATION: u8 = 0x19;
    pub const RESPONSE_INFORMATION: u8 = 0x1A;
    pub const SERVER_REFERENCE: u8 = 0x1C;
    pub const REASON_STRING: u8 = 0x1F;
    pub const RECEIVE_MAXIMUM: u8 = 0x21;
    pub const TOPIC_ALIAS_MAXIMUM: u8 = 0x22;
    pub const TOPIC_ALIAS: u8 = 0x23;
    pub const MAXIMUM_QOS: u8 = 0x24;
    pub const RETAIN_AVAILABLE: u8 = 0x25;
    pub const USER_PROPERTY: u8 = 0x26;
    pub const MAXIMUM_PACKET_SIZE: u8 = 0x27;
    pub const WILDCARD_SUBSCRIPTION_AVAILABLE: u8 = 0x28;
    pub const SUBSCRIPTION_IDENTIFIER_AVAILABLE: u8 = 0x29;
    pub const SHARED_SUBSCRIPTION_AVAILABLE: u8 = 0x2A;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MqttCodecError {
    Malformed(&'static str),
    UnsupportedProtocolVersion(u8),
    PacketTooLarge { size: usize, max: usize },
    Io(String),
}

impl fmt::Display for MqttCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MqttCodecError::Malformed(msg) => write!(f, "malformed MQTT packet: {msg}"),
            MqttCodecError::UnsupportedProtocolVersion(v) => {
                write!(f, "unsupported MQTT protocol level {v}")
            }
            MqttCodecError::PacketTooLarge { size, max } => {
                write!(f, "MQTT packet size {size} exceeds max {max}")
            }
            MqttCodecError::Io(e) => write!(f, "MQTT I/O error: {e}"),
        }
    }
}

impl std::error::Error for MqttCodecError {}

/// Unified MQTT v3.1.1 / v5.0 control packet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Packet {
    Connect(ConnectPacket),
    ConnAck(ConnAckPacket),
    Publish(PublishPacket),
    PubAck(AckPacket),
    PubRec(AckPacket),
    PubRel(AckPacket),
    PubComp(AckPacket),
    Subscribe(SubscribePacket),
    SubAck(SubAckPacket),
    Unsubscribe(UnsubscribePacket),
    UnsubAck(UnsubAckPacket),
    PingReq,
    PingResp,
    Disconnect(DisconnectPacket),
    Auth { reason_code: u8 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WillMessage {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    pub delay_interval_secs: u32,
    pub message_expiry_interval_secs: Option<u32>,
    pub payload_format_indicator: Option<u8>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectPacket {
    pub version: ProtocolVersion,
    pub client_id: String,
    pub clean_start: bool,
    pub keep_alive: u16,
    pub username: Option<String>,
    pub password: Option<Bytes>,
    pub will: Option<WillMessage>,
    /// MQTT v5 Session Expiry Interval (`0` for clean v3.1.1, `u32::MAX` for persistent v3.1.1).
    pub session_expiry_interval: u32,
    pub receive_maximum: Option<u16>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: u16,
    /// MQTT v5 §3.1.2.11.7 `Request Problem Information` (`0x17`). Defaults to `true` (`1`) when
    /// absent on the wire. When `false` (`0`), the server MUST NOT send `Reason String` or
    /// `User Properties` on any packet other than `PUBLISH`, `CONNACK`, or `DISCONNECT`.
    pub request_problem_information: bool,
    pub user_properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConnAckPacket {
    pub session_present: bool,
    pub reason_code: u8,
    pub assigned_client_id: Option<String>,
    pub session_expiry_interval: Option<u32>,
    pub receive_maximum: Option<u16>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: Option<u16>,
    pub reason_string: Option<String>,
    pub retain_available: bool,
    pub wildcard_subscription_available: bool,
    pub subscription_identifiers_available: bool,
    pub shared_subscription_available: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PublishProperties {
    pub payload_format_indicator: Option<u8>,
    pub message_expiry_interval: Option<u32>,
    pub topic_alias: Option<u16>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub subscription_identifiers: Vec<u32>,
    pub content_type: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

impl PublishProperties {
    pub fn to_record_meta(
        &self,
        qos: QoS,
        retain: bool,
        now_ms: u64,
        publisher_client_id: Option<String>,
    ) -> MqttRecordMeta {
        let expiry_at_ms = self
            .message_expiry_interval
            .map(|secs| now_ms.saturating_add((secs as u64).saturating_mul(1000)));
        MqttRecordMeta {
            qos: qos as u8,
            retain,
            payload_format_indicator: self.payload_format_indicator,
            expiry_at_ms,
            content_type: self.content_type.clone(),
            response_topic: self.response_topic.clone(),
            correlation_data: self.correlation_data.clone(),
            user_properties: self.user_properties.clone(),
            publisher_client_id,
        }
    }

    pub fn from_record_meta(meta: &MqttRecordMeta, now_ms: u64) -> Option<Self> {
        let message_expiry_interval = match meta.expiry_at_ms {
            Some(exp_ms) => {
                if exp_ms <= now_ms {
                    return None; // expired
                }
                Some(((exp_ms - now_ms).div_ceil(1000)).min(u32::MAX as u64) as u32)
            }
            None => None,
        };
        Some(Self {
            payload_format_indicator: meta.payload_format_indicator,
            message_expiry_interval,
            topic_alias: None,
            response_topic: meta.response_topic.clone(),
            correlation_data: meta.correlation_data.clone(),
            subscription_identifiers: Vec::new(),
            content_type: meta.content_type.clone(),
            user_properties: meta.user_properties.clone(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishPacket {
    pub dup: bool,
    pub qos: QoS,
    pub retain: bool,
    pub topic: String,
    pub packet_id: Option<u16>,
    pub payload: Bytes,
    pub properties: PublishProperties,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AckPacket {
    pub packet_id: u16,
    pub reason_code: u8,
    pub reason_string: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribeFilter {
    pub filter: String,
    pub max_qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubscribePacket {
    pub packet_id: u16,
    pub subscription_identifier: Option<u32>,
    pub filters: Vec<SubscribeFilter>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SubAckPacket {
    pub packet_id: u16,
    pub reason_codes: Vec<u8>,
    pub reason_string: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsubscribePacket {
    pub packet_id: u16,
    pub filters: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UnsubAckPacket {
    pub packet_id: u16,
    pub reason_codes: Vec<u8>,
    pub reason_string: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DisconnectPacket {
    pub reason_code: u8,
    pub session_expiry_interval: Option<u32>,
    pub reason_string: Option<String>,
}

/// Cancellation-safe incremental MQTT TCP frame reader with `max_packet_bytes` enforcement
/// and Slowloris partial-frame timeout tracking.
pub struct MqttFrameReader {
    buf: BytesMut,
    max_packet_bytes: usize,
    partial_started_at: Option<Instant>,
}

impl MqttFrameReader {
    pub fn new(max_packet_bytes: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(4096),
            max_packet_bytes: max_packet_bytes.max(128),
            partial_started_at: None,
        }
    }

    pub fn has_partial_bytes(&self) -> bool {
        !self.buf.is_empty()
    }

    pub fn partial_deadline(&self, timeout: Duration) -> Option<Instant> {
        self.partial_started_at.map(|t| t + timeout)
    }

    /// Read more bytes from `reader` into the internal buffer (cancellation-safe).
    pub async fn read_more<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> std::io::Result<usize> {
        let was_empty = self.buf.is_empty();
        let n = reader.read_buf(&mut self.buf).await?;
        if was_empty && n > 0 {
            self.partial_started_at = Some(Instant::now());
        }
        Ok(n)
    }

    /// Attempt to decode the next complete MQTT control packet from the buffer.
    ///
    /// Pass `version = None` before `CONNECT` is decoded; once `CONNECT` arrives, pass
    /// `Some(connect.version)` for all subsequent packets on the connection.
    pub fn try_decode(
        &mut self,
        version: Option<ProtocolVersion>,
    ) -> Result<Option<Packet>, MqttCodecError> {
        if self.buf.len() < 2 {
            return Ok(None);
        }
        let Some((rem_len, varint_len)) = decode::peek_varint(&self.buf[1..])? else {
            return Ok(None);
        };
        let header_len = 1 + varint_len;
        let total_len = header_len.saturating_add(rem_len);
        if total_len > self.max_packet_bytes {
            return Err(MqttCodecError::PacketTooLarge {
                size: total_len,
                max: self.max_packet_bytes,
            });
        }
        if self.buf.len() < total_len {
            return Ok(None);
        }

        let frame = self.buf.split_to(total_len).freeze();
        if self.buf.is_empty() {
            self.partial_started_at = None;
        } else {
            self.partial_started_at = Some(Instant::now());
        }

        let pkt = decode::decode_frame(frame, header_len, version)?;
        Ok(Some(pkt))
    }
}

/// Encode `packet` into `dst` while enforcing MQTT v5.0 §3.1.2.11.7 (`Request Problem
/// Information`) and §3.1.2.11.4 (`Maximum Packet Size`):
///
/// - When `request_problem_information` is `false`, `Reason String` (`0x1F`) is stripped from
///   every packet other than `PUBLISH`, `CONNACK`, and `DISCONNECT` (i.e. stripped from
///   `PUBACK`, `PUBREC`, `PUBREL`, `PUBCOMP`, `SUBACK`, and `UNSUBACK`).
/// - When `client_max_packet_size` is `Some(limit)` and encoding with `Reason String` exceeds
///   `limit` bytes, the `Reason String` is stripped and the packet is re-encoded so the broker
///   never exceeds the client's declared `Maximum Packet Size`.
pub fn encode_packet_with_policy(
    version: ProtocolVersion,
    packet: &Packet,
    request_problem_information: bool,
    client_max_packet_size: Option<u32>,
    dst: &mut BytesMut,
) {
    if version != ProtocolVersion::V5 {
        encode::encode_packet(version, packet, dst);
        return;
    }

    let strip_for_rpi = !request_problem_information
        && matches!(
            packet,
            Packet::PubAck(_)
                | Packet::PubRec(_)
                | Packet::PubRel(_)
                | Packet::PubComp(_)
                | Packet::SubAck(_)
                | Packet::UnsubAck(_)
        );

    if strip_for_rpi && packet.has_reason_string() {
        let mut stripped = packet.clone();
        stripped.clear_reason_string();
        encode::encode_packet(version, &stripped, dst);
        return;
    }

    let start_len = dst.len();
    encode::encode_packet(version, packet, dst);

    if let Some(limit) = client_max_packet_size
        && dst.len() - start_len > limit as usize
        && packet.has_reason_string()
    {
        dst.truncate(start_len);
        let mut stripped = packet.clone();
        stripped.clear_reason_string();
        encode::encode_packet(version, &stripped, dst);
    }
}

impl Packet {
    fn has_reason_string(&self) -> bool {
        match self {
            Packet::ConnAck(c) => c.reason_string.as_deref().is_some_and(|s| !s.is_empty()),
            Packet::PubAck(a) | Packet::PubRec(a) | Packet::PubRel(a) | Packet::PubComp(a) => {
                a.reason_string.as_deref().is_some_and(|s| !s.is_empty())
            }
            Packet::SubAck(s) => s.reason_string.as_deref().is_some_and(|s| !s.is_empty()),
            Packet::UnsubAck(u) => u.reason_string.as_deref().is_some_and(|s| !s.is_empty()),
            Packet::Disconnect(d) => d.reason_string.as_deref().is_some_and(|s| !s.is_empty()),
            _ => false,
        }
    }

    fn clear_reason_string(&mut self) {
        match self {
            Packet::ConnAck(c) => c.reason_string = None,
            Packet::PubAck(a) | Packet::PubRec(a) | Packet::PubRel(a) | Packet::PubComp(a) => {
                a.reason_string = None
            }
            Packet::SubAck(s) => s.reason_string = None,
            Packet::UnsubAck(u) => u.reason_string = None,
            Packet::Disconnect(d) => d.reason_string = None,
            _ => {}
        }
    }
}

/// Encode and flush one [`Packet`] onto an async writer.
pub async fn write_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    version: ProtocolVersion,
    packet: &Packet,
) -> std::io::Result<()> {
    let mut buf = BytesMut::with_capacity(128);
    encode::encode_packet(version, packet, &mut buf);
    writer.write_all(&buf).await?;
    writer.flush().await
}

/// Encode and flush one [`Packet`] while honoring MQTT v5.0 `Request Problem Information`
/// (`0x17`) and `Maximum Packet Size` (`0x27`).
pub async fn write_packet_with_policy<W: AsyncWrite + Unpin>(
    writer: &mut W,
    version: ProtocolVersion,
    packet: &Packet,
    request_problem_information: bool,
    client_max_packet_size: Option<u32>,
) -> std::io::Result<()> {
    let mut buf = BytesMut::with_capacity(128);
    encode_packet_with_policy(
        version,
        packet,
        request_problem_information,
        client_max_packet_size,
        &mut buf,
    );
    writer.write_all(&buf).await?;
    writer.flush().await
}

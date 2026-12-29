//! Zero-copy, bounds-checked MQTT v3.1.1 and v5.0 wire protocol codec and frame reader.

pub mod decode;
pub mod encode;
#[cfg(test)]
mod tests;

use std::time::Duration;

use broker_core::record_batch::MqttRecordMetadata;
use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::Instant;

/// Negotiated MQTT wire protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum ProtocolVersion {
    V311 = 4,
    #[default]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(u8)]
pub enum QoS {
    #[default]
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

/// MQTT v5 reason code constants shared across CONNACK, PUBACK/REC/REL/COMP, SUBACK, UNSUBACK,
/// DISCONNECT, and AUTH.
pub mod reason {
    pub const SUCCESS: u8 = 0x00;
    pub const NORMAL_DISCONNECTION: u8 = 0x00;
    pub const GRANTED_QOS_1: u8 = 0x01;
    pub const GRANTED_QOS_2: u8 = 0x02;
    pub const DISCONNECT_WITH_WILL: u8 = 0x04;
    pub const NO_MATCHING_SUBSCRIBERS: u8 = 0x10;
    pub const NO_SUBSCRIPTION_EXISTED: u8 = 0x11;
    pub const CONTINUE_AUTHENTICATION: u8 = 0x18;
    pub const RE_AUTHENTICATE: u8 = 0x19;
    pub const UNSPECIFIED_ERROR: u8 = 0x80;
    pub const MALFORMED_PACKET: u8 = 0x81;
    pub const PROTOCOL_ERROR: u8 = 0x82;
    pub const IMPLEMENTATION_SPECIFIC_ERROR: u8 = 0x83;
    pub const UNSUPPORTED_PROTOCOL_VERSION: u8 = 0x84;
    pub const CLIENT_IDENTIFIER_NOT_VALID: u8 = 0x85;
    pub const BAD_USER_NAME_OR_PASSWORD: u8 = 0x86;
    pub const NOT_AUTHORIZED: u8 = 0x87;
    pub const SERVER_UNAVAILABLE: u8 = 0x88;
    pub const SERVER_BUSY: u8 = 0x89;
    pub const BANNED: u8 = 0x8A;
    pub const SERVER_SHUTTING_DOWN: u8 = 0x8B;
    pub const BAD_AUTHENTICATION_METHOD: u8 = 0x8C;
    pub const KEEP_ALIVE_TIMEOUT: u8 = 0x8D;
    pub const SESSION_TAKEN_OVER: u8 = 0x8E;
    pub const TOPIC_FILTER_INVALID: u8 = 0x8F;
    pub const TOPIC_NAME_INVALID: u8 = 0x90;
    pub const PACKET_IDENTIFIER_IN_USE: u8 = 0x91;
    pub const PACKET_IDENTIFIER_NOT_FOUND: u8 = 0x92;
    pub const RECEIVE_MAXIMUM_EXCEEDED: u8 = 0x93;
    pub const TOPIC_ALIAS_INVALID: u8 = 0x94;
    pub const PACKET_TOO_LARGE: u8 = 0x95;
    pub const MESSAGE_RATE_TOO_HIGH: u8 = 0x96;
    pub const QUOTA_EXCEEDED: u8 = 0x97;
    pub const ADMINISTRATIVE_ACTION: u8 = 0x98;
    pub const PAYLOAD_FORMAT_INVALID: u8 = 0x99;
    pub const RETAIN_NOT_SUPPORTED: u8 = 0x9A;
    pub const QOS_NOT_SUPPORTED: u8 = 0x9B;
    pub const USE_ANOTHER_SERVER: u8 = 0x9C;
    pub const SERVER_MOVED: u8 = 0x9D;
    pub const SHARED_SUBSCRIPTIONS_NOT_SUPPORTED: u8 = 0x9E;
    pub const CONNECTION_RATE_EXCEEDED: u8 = 0x9F;
    pub const MAXIMUM_CONNECT_TIME: u8 = 0xA0;
    pub const SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED: u8 = 0xA1;
    pub const WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED: u8 = 0xA2;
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

#[derive(snafu::Snafu)]
#[snafu(visibility(pub))]
#[snafu_virtstack::stack_trace_debug]
pub enum MqttCodecError {
    #[snafu(display("malformed MQTT packet: {message}"))]
    Malformed {
        message: &'static str,
        #[snafu(implicit)]
        location: snafu::Location,
    },
    #[snafu(display("MQTT protocol error: {message}"))]
    ProtocolError {
        message: &'static str,
        #[snafu(implicit)]
        location: snafu::Location,
    },
    #[snafu(display("unsupported MQTT protocol level {version}"))]
    UnsupportedProtocolVersion {
        version: u8,
        #[snafu(implicit)]
        location: snafu::Location,
    },
    #[snafu(display("MQTT packet size {size} exceeds max {max}"))]
    PacketTooLarge {
        size: usize,
        max: usize,
        #[snafu(implicit)]
        location: snafu::Location,
    },
    #[snafu(display("MQTT I/O error: {message}"))]
    Io {
        message: String,
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

impl MqttCodecError {
    #[track_caller]
    pub fn malformed(message: &'static str) -> Self {
        MalformedSnafu { message }.build()
    }

    #[track_caller]
    pub fn protocol_error(message: &'static str) -> Self {
        ProtocolSnafu { message }.build()
    }

    #[track_caller]
    pub fn unsupported_protocol_version(version: u8) -> Self {
        UnsupportedProtocolVersionSnafu { version }.build()
    }

    #[track_caller]
    pub fn io(message: impl Into<String>) -> Self {
        IoSnafu {
            message: message.into(),
        }
        .build()
    }

    /// Map codec error to the appropriate MQTT v5.0 Disconnect/ConnAck Reason Code (§4.13.1).
    pub fn v5_reason_code(&self) -> u8 {
        match self {
            Self::Malformed { .. } => reason::MALFORMED_PACKET,
            Self::ProtocolError { .. } => reason::PROTOCOL_ERROR,
            Self::UnsupportedProtocolVersion { .. } => reason::UNSUPPORTED_PROTOCOL_VERSION,
            Self::PacketTooLarge { .. } => reason::PACKET_TOO_LARGE,
            Self::Io { .. } => reason::UNSPECIFIED_ERROR,
        }
    }
}

/// Returned by [`encode_packet_with_policy`] when a packet still exceeds the peer's declared
/// `Maximum Packet Size` (`0x27`) even after stripping optional diagnostic properties.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketExceedsClientMax {
    pub encoded_bytes: usize,
    pub max_bytes: usize,
}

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
    Auth(AuthPacket),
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
    /// MQTT v5 §3.1.2.11.6 `Request Response Information` (`0x19`). Defaults to `false` (`0`).
    pub request_response_information: bool,
    /// MQTT v5 §3.1.2.11.7 `Request Problem Information` (`0x17`). Defaults to `true` (`1`).
    pub request_problem_information: bool,
    /// MQTT v5 §3.1.2.11.9 `Authentication Method` (`0x15`).
    pub auth_method: Option<String>,
    /// MQTT v5 §3.1.2.11.10 `Authentication Data` (`0x16`).
    pub auth_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
}

impl Default for ConnectPacket {
    fn default() -> Self {
        Self {
            version: ProtocolVersion::V5,
            client_id: String::new(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            session_expiry_interval: 0,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_response_information: false,
            request_problem_information: true,
            auth_method: None,
            auth_data: None,
            user_properties: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConnAckPacket {
    pub session_present: bool,
    pub reason_code: u8,
    pub assigned_client_id: Option<String>,
    pub session_expiry_interval: Option<u32>,
    pub receive_maximum: Option<u16>,
    /// MQTT v5 §3.2.2.3.4 `Maximum QoS` (`0x24`): `Some(0)` or `Some(1)` (`None` / `Some(2)` = QoS 2).
    pub maximum_qos: Option<u8>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: Option<u16>,
    pub server_keep_alive: Option<u16>,
    pub response_information: Option<String>,
    pub server_reference: Option<String>,
    pub auth_method: Option<String>,
    pub auth_data: Option<Bytes>,
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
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
    ) -> MqttRecordMetadata {
        let expiry_at_ms = self
            .message_expiry_interval
            .map(|secs| now_ms.saturating_add((secs as u64).saturating_mul(1000)));
        MqttRecordMetadata {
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

    pub fn from_record_metadata(metadata: &MqttRecordMetadata, now_ms: u64) -> Option<Self> {
        let message_expiry_interval = match metadata.expiry_at_ms {
            Some(exp_ms) => {
                if exp_ms <= now_ms {
                    return None; // expired before onward delivery started ([MQTT-3.3.2-5])
                }
                Some(((exp_ms - now_ms).div_ceil(1000)).min(u32::MAX as u64) as u32)
            }
            None => None,
        };
        Some(Self {
            payload_format_indicator: metadata.payload_format_indicator,
            message_expiry_interval,
            topic_alias: None,
            response_topic: metadata.response_topic.clone(),
            correlation_data: metadata.correlation_data.clone(),
            subscription_identifiers: Vec::new(),
            content_type: metadata.content_type.clone(),
            user_properties: metadata.user_properties.clone(),
        })
    }

    /// Reconstruct properties for retransmitting an already-sent `PublishSent` packet after
    /// reconnect (`[MQTT-4.3.3-7]`, `[MQTT-4.4.0-1]`): message expiry MUST NOT discard an
    /// already-sent QoS 2 (or unacked QoS 1) packet; remaining interval saturates at `0`.
    pub fn from_record_metadata_for_retry(metadata: &MqttRecordMetadata, now_ms: u64) -> Self {
        let message_expiry_interval = metadata.expiry_at_ms.map(|exp_ms| {
            if exp_ms <= now_ms {
                0
            } else {
                ((exp_ms - now_ms).div_ceil(1000)).min(u32::MAX as u64) as u32
            }
        });
        Self {
            payload_format_indicator: metadata.payload_format_indicator,
            message_expiry_interval,
            topic_alias: None,
            response_topic: metadata.response_topic.clone(),
            correlation_data: metadata.correlation_data.clone(),
            subscription_identifiers: Vec::new(),
            content_type: metadata.content_type.clone(),
            user_properties: metadata.user_properties.clone(),
        }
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
    pub server_reference: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

/// MQTT v5.0 `AUTH` control packet (§3.15).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthPacket {
    pub reason_code: u8,
    pub auth_method: Option<String>,
    pub auth_data: Option<Bytes>,
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

/// Cancellation-safe incremental MQTT frame reader with `max_packet_bytes` enforcement,
/// optional strict Unicode filtering (§1.5.4 / §5.4.9), and Slowloris partial-frame timeout tracking.
pub struct MqttFrameReader {
    buf: BytesMut,
    max_packet_bytes: usize,
    reject_disallowed_unicode: bool,
    partial_started_at: Option<Instant>,
}

impl MqttFrameReader {
    pub fn new(max_packet_bytes: usize) -> Self {
        Self::with_strict_unicode(max_packet_bytes, false)
    }

    pub fn with_strict_unicode(max_packet_bytes: usize, reject_disallowed_unicode: bool) -> Self {
        Self {
            buf: BytesMut::with_capacity(256),
            max_packet_bytes: max_packet_bytes.max(128),
            reject_disallowed_unicode,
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
        if self.buf.capacity() - self.buf.len() < 128 {
            self.buf.reserve(if was_empty { 256 } else { 4096 });
        }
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
            return PacketTooLargeSnafu {
                size: total_len,
                max: self.max_packet_bytes,
            }
            .fail();
        }
        if self.buf.len() < total_len {
            return Ok(None);
        }

        let frame = self.buf.split_to(total_len).freeze();
        if self.buf.is_empty() {
            self.partial_started_at = None;
            if self.buf.capacity() > 4096 {
                self.buf = BytesMut::with_capacity(256);
            }
        } else {
            self.partial_started_at = Some(Instant::now());
        }

        let pkt = decode::decode_frame_with_options(
            frame,
            header_len,
            version,
            self.reject_disallowed_unicode,
        )?;
        Ok(Some(pkt))
    }
}

/// Encode `packet` into `dst` while enforcing MQTT v5.0 §3.1.2.11.7 (`Request Problem
/// Information`) and §3.1.2.11.4 (`Maximum Packet Size`, `[MQTT-3.1.2-24]`/`[MQTT-3.1.2-25]`):
///
/// - When `request_problem_information` is `false`, `Reason String` (`0x1F`) and `User Properties`
///   are stripped from every packet other than `PUBLISH`, `CONNACK`, and `DISCONNECT`.
/// - When `client_max_packet_size` is `Some(limit)` and encoding exceeds `limit` bytes, optional
///   diagnostic properties (`Reason String` / `User Properties` on non-PUBLISH packets) are
///   stripped and re-encoded. If the packet STILL exceeds `limit`, `dst` is truncated back to its
///   initial length and `Err(PacketExceedsClientMax)` is returned so the caller never sends an
///   oversized packet (`[MQTT-3.1.2-24]`).
pub fn encode_packet_with_policy(
    version: ProtocolVersion,
    packet: &Packet,
    request_problem_information: bool,
    client_max_packet_size: Option<u32>,
    dst: &mut BytesMut,
) -> Result<(), PacketExceedsClientMax> {
    if version != ProtocolVersion::V5 {
        encode::encode_packet(version, packet, dst);
        return Ok(());
    }

    let start_len = dst.len();
    let strip_for_rpi = !request_problem_information
        && matches!(
            packet,
            Packet::PubAck(_)
                | Packet::PubRec(_)
                | Packet::PubRel(_)
                | Packet::PubComp(_)
                | Packet::SubAck(_)
                | Packet::UnsubAck(_)
                | Packet::Auth(_)
        );

    if strip_for_rpi && packet.has_diagnostic_properties() {
        let mut stripped = packet.clone();
        stripped.clear_diagnostic_properties();
        encode::encode_packet(version, &stripped, dst);
    } else {
        encode::encode_packet(version, packet, dst);
    }

    if let Some(limit) = client_max_packet_size {
        let limit_usize = limit as usize;
        let encoded_len = dst.len() - start_len;
        if encoded_len > limit_usize {
            if packet.has_diagnostic_properties() {
                dst.truncate(start_len);
                let mut stripped = packet.clone();
                stripped.clear_diagnostic_properties();
                encode::encode_packet(version, &stripped, dst);
            }
            let final_len = dst.len() - start_len;
            if final_len > limit_usize {
                dst.truncate(start_len);
                return Err(PacketExceedsClientMax {
                    encoded_bytes: final_len,
                    max_bytes: limit_usize,
                });
            }
        }
    }
    Ok(())
}

impl Packet {
    fn has_diagnostic_properties(&self) -> bool {
        match self {
            Packet::ConnAck(c) => {
                c.reason_string.as_deref().is_some_and(|s| !s.is_empty())
                    || !c.user_properties.is_empty()
            }
            Packet::PubAck(a) | Packet::PubRec(a) | Packet::PubRel(a) | Packet::PubComp(a) => {
                a.reason_string.as_deref().is_some_and(|s| !s.is_empty())
            }
            Packet::SubAck(s) => s.reason_string.as_deref().is_some_and(|s| !s.is_empty()),
            Packet::UnsubAck(u) => u.reason_string.as_deref().is_some_and(|s| !s.is_empty()),
            Packet::Disconnect(d) => {
                d.reason_string.as_deref().is_some_and(|s| !s.is_empty())
                    || !d.user_properties.is_empty()
            }
            Packet::Auth(a) => {
                a.reason_string.as_deref().is_some_and(|s| !s.is_empty())
                    || !a.user_properties.is_empty()
            }
            _ => false,
        }
    }

    fn clear_diagnostic_properties(&mut self) {
        match self {
            Packet::ConnAck(c) => {
                c.reason_string = None;
                c.user_properties.clear();
            }
            Packet::PubAck(a) | Packet::PubRec(a) | Packet::PubRel(a) | Packet::PubComp(a) => {
                a.reason_string = None;
            }
            Packet::SubAck(s) => s.reason_string = None,
            Packet::UnsubAck(u) => u.reason_string = None,
            Packet::Disconnect(d) => {
                d.reason_string = None;
                d.user_properties.clear();
            }
            Packet::Auth(a) => {
                a.reason_string = None;
                a.user_properties.clear();
            }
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
///
/// Returns `Ok(true)` if written, or `Ok(false)` if discarded because it exceeded
/// `client_max_packet_size` (`[MQTT-3.1.2-24]`/`[MQTT-3.1.2-25]`).
pub async fn write_packet_with_policy<W: AsyncWrite + Unpin>(
    writer: &mut W,
    version: ProtocolVersion,
    packet: &Packet,
    request_problem_information: bool,
    client_max_packet_size: Option<u32>,
) -> std::io::Result<bool> {
    let mut buf = BytesMut::with_capacity(128);
    if encode_packet_with_policy(
        version,
        packet,
        request_problem_information,
        client_max_packet_size,
        &mut buf,
    )
    .is_err()
    {
        return Ok(false);
    }
    writer.write_all(&buf).await?;
    writer.flush().await?;
    Ok(true)
}

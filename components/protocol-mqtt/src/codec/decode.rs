//! Bounds-checked MQTT v3.1.1 and v5.0 packet decoder (zero panics on malformed input).
//!
//! Enforces minimal Variable Byte Integer encoding (§1.5.5), duplicate single-value property
//! rejection (§2.2.2.2), trailing-byte checks, wildcard-free `Response Topic` (`[MQTT-3.3.2-14]`),
//! `Payload Format Indicator` bounds, `AUTH` fixed-header & reason-code validation, and optional
//! disallowed Unicode code point rejection (§1.5.4 / §5.4.9).

use bytes::Bytes;

use crate::codec::{
    AckPacket, AuthPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError, Packet,
    ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket, SubscribeFilter,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, WillMessage, prop_id, reason,
};

/// Peek an MQTT Variable Byte Integer (`1..=4` bytes) from `src`, enforcing minimal encoding
/// (MQTT 5.0 §1.5.5 Table 1-1: a multi-byte encoding MUST NOT end in `0x00`).
///
/// Returns `Ok(None)` if more bytes are needed, `Ok(Some((value, bytes_consumed)))` if complete,
/// or `Err(Malformed)` if the varint exceeds 4 bytes / `268_435_455` or is non-minimal.
pub fn peek_varint(src: &[u8]) -> Result<Option<(usize, usize)>, MqttCodecError> {
    let mut multiplier: usize = 1;
    let mut value: usize = 0;
    for (i, &byte) in src.iter().take(4).enumerate() {
        value += ((byte & 0x7F) as usize) * multiplier;
        if (byte & 0x80) == 0 {
            if i > 0 && byte == 0 {
                return Err(MqttCodecError::malformed(
                    "non-minimal variable byte integer encoding",
                ));
            }
            return Ok(Some((value, i + 1)));
        }
        if i == 3 {
            return Err(MqttCodecError::malformed("variable byte integer > 4 bytes"));
        }
        multiplier *= 128;
    }
    Ok(None)
}

/// Decode one complete MQTT frame (`frame` starts at byte 0 = fixed header byte 1;
/// `body_offset = 1 + remaining_length_varint_bytes`).
pub fn decode_frame(
    frame: Bytes,
    body_offset: usize,
    version: Option<ProtocolVersion>,
) -> Result<Packet, MqttCodecError> {
    decode_frame_with_options(frame, body_offset, version, false)
}

/// Decode one complete MQTT frame with optional strict disallowed-Unicode filtering (§1.5.4/§5.4.9).
pub fn decode_frame_with_options(
    frame: Bytes,
    body_offset: usize,
    version: Option<ProtocolVersion>,
    reject_disallowed_unicode: bool,
) -> Result<Packet, MqttCodecError> {
    let fixed = frame[0];
    let packet_type = fixed >> 4;
    let flags = fixed & 0x0F;
    let body = frame.slice(body_offset..);

    match packet_type {
        1 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed("CONNECT reserved flags non-zero"));
            }
            decode_connect(body, reject_disallowed_unicode).map(Packet::Connect)
        }
        2 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed("CONNACK reserved flags non-zero"));
            }
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_connack(body, ver, reject_disallowed_unicode).map(Packet::ConnAck)
        }
        3 => {
            let ver = version.ok_or(MqttCodecError::protocol_error("PUBLISH before CONNECT"))?;
            decode_publish(flags, body, ver, reject_disallowed_unicode).map(Packet::Publish)
        }
        4 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed("PUBACK reserved flags non-zero"));
            }
            let ver = version.ok_or(MqttCodecError::protocol_error("PUBACK before CONNECT"))?;
            decode_ack(body, ver, reject_disallowed_unicode).map(Packet::PubAck)
        }
        5 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed("PUBREC reserved flags non-zero"));
            }
            let ver = version.ok_or(MqttCodecError::protocol_error("PUBREC before CONNECT"))?;
            decode_ack(body, ver, reject_disallowed_unicode).map(Packet::PubRec)
        }
        6 => {
            if flags != 0x02 {
                return Err(MqttCodecError::malformed("PUBREL fixed flags must be 0x02"));
            }
            let ver = version.ok_or(MqttCodecError::protocol_error("PUBREL before CONNECT"))?;
            decode_ack(body, ver, reject_disallowed_unicode).map(Packet::PubRel)
        }
        7 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed("PUBCOMP reserved flags non-zero"));
            }
            let ver = version.ok_or(MqttCodecError::protocol_error("PUBCOMP before CONNECT"))?;
            decode_ack(body, ver, reject_disallowed_unicode).map(Packet::PubComp)
        }
        8 => {
            if flags != 0x02 {
                return Err(MqttCodecError::malformed(
                    "SUBSCRIBE fixed flags must be 0x02",
                ));
            }
            let ver = version.ok_or(MqttCodecError::protocol_error("SUBSCRIBE before CONNECT"))?;
            decode_subscribe(body, ver, reject_disallowed_unicode).map(Packet::Subscribe)
        }
        9 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed("SUBACK reserved flags non-zero"));
            }
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_suback(body, ver, reject_disallowed_unicode).map(Packet::SubAck)
        }
        10 => {
            if flags != 0x02 {
                return Err(MqttCodecError::malformed(
                    "UNSUBSCRIBE fixed flags must be 0x02",
                ));
            }
            let ver =
                version.ok_or(MqttCodecError::protocol_error("UNSUBSCRIBE before CONNECT"))?;
            decode_unsubscribe(body, ver, reject_disallowed_unicode).map(Packet::Unsubscribe)
        }
        11 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed(
                    "UNSUBACK reserved flags non-zero",
                ));
            }
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_unsuback(body, ver, reject_disallowed_unicode).map(Packet::UnsubAck)
        }
        12 => {
            if flags != 0 || !body.is_empty() {
                return Err(MqttCodecError::malformed("invalid PINGREQ"));
            }
            Ok(Packet::PingReq)
        }
        13 => {
            if flags != 0 || !body.is_empty() {
                return Err(MqttCodecError::malformed("invalid PINGRESP"));
            }
            Ok(Packet::PingResp)
        }
        14 => {
            if flags != 0 {
                return Err(MqttCodecError::malformed(
                    "DISCONNECT reserved flags non-zero",
                ));
            }
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_disconnect(body, ver, reject_disallowed_unicode).map(Packet::Disconnect)
        }
        15 => {
            // [MQTT-3.15.1-1]: AUTH fixed-header reserved flags MUST be 0; AUTH is v5.0 only.
            if flags != 0 {
                return Err(MqttCodecError::malformed("AUTH reserved flags non-zero"));
            }
            if version == Some(ProtocolVersion::V311) {
                return Err(MqttCodecError::malformed("AUTH packet invalid in v3.1.1"));
            }
            decode_auth(body, reject_disallowed_unicode).map(Packet::Auth)
        }
        _ => Err(MqttCodecError::malformed(
            "unknown MQTT control packet type",
        )),
    }
}

/// Returns `true` if `ch` is a Unicode control character (`U+0001..=U+001F`, `U+007F..=U+009F`)
/// or Unicode non-character (`U+FDD0..=U+FDEF`, `U+xFFFE`, `U+xFFFF`) per MQTT §1.5.4 / §5.4.9.
fn is_disallowed_unicode(ch: char) -> bool {
    let cp = ch as u32;
    (0x0001..=0x001F).contains(&cp)
        || (0x007F..=0x009F).contains(&cp)
        || (0xFDD0..=0xFDEF).contains(&cp)
        || (cp & 0xFFFF) >= 0xFFFE
}

/// Reject duplicate single-occurrence MQTT 5.0 property (§2.2.2.2).
fn set_once<T>(slot: &mut Option<T>, val: T, msg: &'static str) -> Result<(), MqttCodecError> {
    if slot.is_some() {
        return Err(MqttCodecError::protocol_error(msg));
    }
    *slot = Some(val);
    Ok(())
}

struct SliceReader {
    buf: Bytes,
    pos: usize,
    reject_disallowed_unicode: bool,
}

impl SliceReader {
    fn new(buf: Bytes, reject_disallowed_unicode: bool) -> Self {
        Self {
            buf,
            pos: 0,
            reject_disallowed_unicode,
        }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn ensure_exhausted(&self, msg: &'static str) -> Result<(), MqttCodecError> {
        if self.remaining() > 0 {
            return Err(MqttCodecError::malformed(msg));
        }
        Ok(())
    }

    fn read_u8(&mut self) -> Result<u8, MqttCodecError> {
        if self.remaining() < 1 {
            return Err(MqttCodecError::malformed("unexpected EOF reading u8"));
        }
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }

    fn read_u16(&mut self) -> Result<u16, MqttCodecError> {
        if self.remaining() < 2 {
            return Err(MqttCodecError::malformed("unexpected EOF reading u16"));
        }
        let v = u16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
        self.pos += 2;
        Ok(v)
    }

    fn read_u32(&mut self) -> Result<u32, MqttCodecError> {
        if self.remaining() < 4 {
            return Err(MqttCodecError::malformed("unexpected EOF reading u32"));
        }
        let v = u32::from_be_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(v)
    }

    fn read_varint(&mut self) -> Result<usize, MqttCodecError> {
        let Some((val, consumed)) = peek_varint(&self.buf[self.pos..])? else {
            return Err(MqttCodecError::malformed("unexpected EOF reading varint"));
        };
        self.pos += consumed;
        Ok(val)
    }

    fn read_bytes(&mut self) -> Result<Bytes, MqttCodecError> {
        let len = self.read_u16()? as usize;
        if self.remaining() < len {
            return Err(MqttCodecError::malformed(
                "unexpected EOF reading length-prefixed bytes",
            ));
        }
        let slice = self.buf.slice(self.pos..self.pos + len);
        self.pos += len;
        Ok(slice)
    }

    fn read_string(&mut self) -> Result<String, MqttCodecError> {
        let raw = self.read_bytes()?;
        let s = std::str::from_utf8(&raw)
            .map_err(|_| MqttCodecError::malformed("invalid UTF-8 string"))?;
        if s.contains('\0') {
            return Err(MqttCodecError::malformed("UTF-8 string contains NUL"));
        }
        if self.reject_disallowed_unicode && s.chars().any(is_disallowed_unicode) {
            return Err(MqttCodecError::malformed(
                "UTF-8 string contains disallowed Unicode control/non-character",
            ));
        }
        Ok(s.to_string())
    }

    fn read_rest(&mut self) -> Bytes {
        let slice = self.buf.slice(self.pos..);
        self.pos = self.buf.len();
        slice
    }

    fn read_slice_sub(&mut self, len: usize) -> Result<SliceReader, MqttCodecError> {
        if self.remaining() < len {
            return Err(MqttCodecError::malformed(
                "properties length exceeds remaining packet",
            ));
        }
        let sub = self.buf.slice(self.pos..self.pos + len);
        self.pos += len;
        Ok(SliceReader::new(sub, self.reject_disallowed_unicode))
    }
}

fn validate_response_topic(rt: &str) -> Result<(), MqttCodecError> {
    if rt.contains('+') || rt.contains('#') {
        return Err(MqttCodecError::protocol_error(
            "response topic MUST NOT contain wildcard characters",
        ));
    }
    Ok(())
}

fn decode_connect(
    body: Bytes,
    reject_disallowed_unicode: bool,
) -> Result<ConnectPacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let proto_name = r.read_string()?;
    if proto_name != "MQTT" {
        return Err(MqttCodecError::malformed("invalid protocol name"));
    }
    let level = r.read_u8()?;
    let version = ProtocolVersion::from_level(level)
        .ok_or(MqttCodecError::unsupported_protocol_version(level))?;

    let connect_flags = r.read_u8()?;
    if (connect_flags & 0x01) != 0 {
        return Err(MqttCodecError::malformed(
            "CONNECT reserved bit 0 must be 0",
        ));
    }
    let clean_start = (connect_flags & 0x02) != 0;
    let will_flag = (connect_flags & 0x04) != 0;
    let will_qos_raw = (connect_flags >> 3) & 0x03;
    let will_retain = (connect_flags & 0x20) != 0;
    let password_flag = (connect_flags & 0x40) != 0;
    let username_flag = (connect_flags & 0x80) != 0;
    // [MQTT-3.1.2-22]: In MQTT 3.1.1, if the User Name Flag is 0, the Password Flag MUST be 0.
    if version == ProtocolVersion::V311 && password_flag && !username_flag {
        return Err(MqttCodecError::malformed(
            "v3.1.1 password flag set without username flag",
        ));
    }

    let will_qos = if will_flag {
        QoS::from_u8(will_qos_raw).ok_or(MqttCodecError::malformed("invalid will QoS"))?
    } else {
        if will_qos_raw != 0 || will_retain {
            return Err(MqttCodecError::malformed(
                "will QoS/retain must be 0 when will flag is 0",
            ));
        }
        QoS::AtMostOnce
    };

    let keep_alive = r.read_u16()?;

    let mut session_expiry_opt: Option<u32> = None;
    let mut receive_maximum: Option<u16> = None;
    let mut maximum_packet_size: Option<u32> = None;
    let mut topic_alias_maximum_opt: Option<u16> = None;
    let mut request_response_information: Option<bool> = None;
    let mut request_problem_information: Option<bool> = None;
    let mut auth_method: Option<String> = None;
    let mut auth_data: Option<Bytes> = None;
    let mut user_properties = Vec::new();

    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            let pid = pr.read_u8()?;
            match pid {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    let v = pr.read_u32()?;
                    set_once(
                        &mut session_expiry_opt,
                        v,
                        "duplicate session expiry interval",
                    )?;
                }
                prop_id::RECEIVE_MAXIMUM => {
                    let rm = pr.read_u16()?;
                    if rm == 0 {
                        return Err(MqttCodecError::protocol_error(
                            "receive maximum cannot be 0",
                        ));
                    }
                    set_once(&mut receive_maximum, rm, "duplicate receive maximum")?;
                }
                prop_id::MAXIMUM_PACKET_SIZE => {
                    let mp = pr.read_u32()?;
                    if mp == 0 {
                        return Err(MqttCodecError::protocol_error(
                            "maximum packet size cannot be 0",
                        ));
                    }
                    set_once(
                        &mut maximum_packet_size,
                        mp,
                        "duplicate maximum packet size",
                    )?;
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => {
                    let tam = pr.read_u16()?;
                    set_once(
                        &mut topic_alias_maximum_opt,
                        tam,
                        "duplicate topic alias maximum",
                    )?;
                }
                prop_id::REQUEST_PROBLEM_INFORMATION => {
                    let v = pr.read_u8()?;
                    let b = match v {
                        0 => false,
                        1 => true,
                        _ => {
                            return Err(MqttCodecError::protocol_error(
                                "request problem information must be 0 or 1",
                            ));
                        }
                    };
                    set_once(
                        &mut request_problem_information,
                        b,
                        "duplicate request problem information property",
                    )?;
                }
                prop_id::REQUEST_RESPONSE_INFORMATION => {
                    let v = pr.read_u8()?;
                    let b = match v {
                        0 => false,
                        1 => true,
                        _ => {
                            return Err(MqttCodecError::protocol_error(
                                "request response information must be 0 or 1",
                            ));
                        }
                    };
                    set_once(
                        &mut request_response_information,
                        b,
                        "duplicate request response information property",
                    )?;
                }
                prop_id::AUTHENTICATION_METHOD => {
                    let m = pr.read_string()?;
                    set_once(&mut auth_method, m, "duplicate authentication method")?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    let d = pr.read_bytes()?;
                    set_once(&mut auth_data, d, "duplicate authentication data")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    user_properties.push((k, v));
                }
                _ => return Err(MqttCodecError::malformed("unknown CONNECT v5 property")),
            }
        }
        // §3.1.2.11.10: Authentication Data without Authentication Method is a Protocol Error.
        if auth_data.is_some() && auth_method.is_none() {
            return Err(MqttCodecError::protocol_error(
                "authentication data without authentication method",
            ));
        }
    }

    let session_expiry_interval: u32 = match version {
        ProtocolVersion::V311 => {
            if clean_start {
                0
            } else {
                u32::MAX
            }
        }
        ProtocolVersion::V5 => session_expiry_opt.unwrap_or(0),
    };

    let client_id = r.read_string()?;

    let will = if will_flag {
        let mut delay_interval_opt: Option<u32> = None;
        let mut message_expiry_interval_secs: Option<u32> = None;
        let mut payload_format_indicator: Option<u8> = None;
        let mut content_type: Option<String> = None;
        let mut response_topic: Option<String> = None;
        let mut correlation_data: Option<Bytes> = None;
        let mut will_user_props = Vec::new();

        if version == ProtocolVersion::V5 {
            let wp_len = r.read_varint()?;
            let mut wr = r.read_slice_sub(wp_len)?;
            while wr.remaining() > 0 {
                let pid = wr.read_u8()?;
                match pid {
                    prop_id::WILL_DELAY_INTERVAL => {
                        let d = wr.read_u32()?;
                        set_once(&mut delay_interval_opt, d, "duplicate will delay interval")?;
                    }
                    prop_id::PAYLOAD_FORMAT_INDICATOR => {
                        let pfi = wr.read_u8()?;
                        if pfi > 1 {
                            return Err(MqttCodecError::malformed(
                                "will payload format indicator must be 0 or 1",
                            ));
                        }
                        set_once(
                            &mut payload_format_indicator,
                            pfi,
                            "duplicate will payload format indicator",
                        )?;
                    }
                    prop_id::MESSAGE_EXPIRY_INTERVAL => {
                        let exp = wr.read_u32()?;
                        set_once(
                            &mut message_expiry_interval_secs,
                            exp,
                            "duplicate will message expiry interval",
                        )?;
                    }
                    prop_id::CONTENT_TYPE => {
                        let ct = wr.read_string()?;
                        set_once(&mut content_type, ct, "duplicate will content type")?;
                    }
                    prop_id::RESPONSE_TOPIC => {
                        let rt = wr.read_string()?;
                        validate_response_topic(&rt)?;
                        set_once(&mut response_topic, rt, "duplicate will response topic")?;
                    }
                    prop_id::CORRELATION_DATA => {
                        let cd = wr.read_bytes()?;
                        set_once(&mut correlation_data, cd, "duplicate will correlation data")?;
                    }
                    prop_id::USER_PROPERTY => {
                        let k = wr.read_string()?;
                        let v = wr.read_string()?;
                        will_user_props.push((k, v));
                    }
                    _ => return Err(MqttCodecError::malformed("unknown Will v5 property")),
                }
            }
        }
        let topic = r.read_string()?;
        let payload = r.read_bytes()?;
        Some(WillMessage {
            topic,
            payload,
            qos: will_qos,
            retain: will_retain,
            delay_interval_secs: delay_interval_opt.unwrap_or(0),
            message_expiry_interval_secs,
            payload_format_indicator,
            content_type,
            response_topic,
            correlation_data,
            user_properties: will_user_props,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(r.read_string()?)
    } else {
        None
    };
    let password = if password_flag {
        Some(r.read_bytes()?)
    } else {
        None
    };

    r.ensure_exhausted("trailing bytes in CONNECT packet")?;

    Ok(ConnectPacket {
        version,
        client_id,
        clean_start,
        keep_alive,
        username,
        password,
        will,
        session_expiry_interval,
        receive_maximum,
        maximum_packet_size,
        topic_alias_maximum: topic_alias_maximum_opt.unwrap_or(0),
        request_response_information: request_response_information.unwrap_or(false),
        request_problem_information: request_problem_information.unwrap_or(true),
        auth_method,
        auth_data,
        user_properties,
    })
}

fn decode_connack(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<ConnAckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let ack_flags = r.read_u8()?;
    if (ack_flags & 0xFE) != 0 {
        return Err(MqttCodecError::malformed(
            "CONNACK reserved acknowledge flags non-zero",
        ));
    }
    let reason_code = r.read_u8()?;
    let mut pkt = ConnAckPacket {
        session_present: (ack_flags & 0x01) != 0,
        reason_code,
        retain_available: true,
        wildcard_subscription_available: true,
        subscription_identifiers_available: true,
        shared_subscription_available: true,
        ..Default::default()
    };
    if version == ProtocolVersion::V5 && r.remaining() > 0 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        let mut seen_retain = false;
        let mut seen_wildcard = false;
        let mut seen_sub_id = false;
        let mut seen_shared = false;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    let v = pr.read_u32()?;
                    set_once(
                        &mut pkt.session_expiry_interval,
                        v,
                        "duplicate CONNACK session expiry",
                    )?;
                }
                prop_id::RECEIVE_MAXIMUM => {
                    let rm = pr.read_u16()?;
                    if rm == 0 {
                        return Err(MqttCodecError::protocol_error(
                            "CONNACK receive maximum cannot be 0",
                        ));
                    }
                    set_once(
                        &mut pkt.receive_maximum,
                        rm,
                        "duplicate CONNACK receive max",
                    )?;
                }
                prop_id::MAXIMUM_QOS => {
                    let q = pr.read_u8()?;
                    if q > 1 {
                        return Err(MqttCodecError::protocol_error(
                            "CONNACK maximum QoS must be 0 or 1",
                        ));
                    }
                    set_once(&mut pkt.maximum_qos, q, "duplicate CONNACK maximum QoS")?;
                }
                prop_id::RETAIN_AVAILABLE => {
                    if seen_retain {
                        return Err(MqttCodecError::protocol_error(
                            "duplicate CONNACK retain available",
                        ));
                    }
                    seen_retain = true;
                    let v = pr.read_u8()?;
                    if v > 1 {
                        return Err(MqttCodecError::malformed("retain available must be 0/1"));
                    }
                    pkt.retain_available = v != 0;
                }
                prop_id::MAXIMUM_PACKET_SIZE => {
                    let mp = pr.read_u32()?;
                    if mp == 0 {
                        return Err(MqttCodecError::protocol_error(
                            "CONNACK maximum packet size cannot be 0",
                        ));
                    }
                    set_once(
                        &mut pkt.maximum_packet_size,
                        mp,
                        "duplicate CONNACK maximum packet size",
                    )?;
                }
                prop_id::ASSIGNED_CLIENT_IDENTIFIER => {
                    let cid = pr.read_string()?;
                    set_once(
                        &mut pkt.assigned_client_id,
                        cid,
                        "duplicate CONNACK assigned client id",
                    )?;
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => {
                    let tam = pr.read_u16()?;
                    set_once(
                        &mut pkt.topic_alias_maximum,
                        tam,
                        "duplicate CONNACK topic alias max",
                    )?;
                }
                prop_id::REASON_STRING => {
                    let rs = pr.read_string()?;
                    set_once(
                        &mut pkt.reason_string,
                        rs,
                        "duplicate CONNACK reason string",
                    )?;
                }
                prop_id::RESPONSE_INFORMATION => {
                    let ri = pr.read_string()?;
                    set_once(
                        &mut pkt.response_information,
                        ri,
                        "duplicate CONNACK response information",
                    )?;
                }
                prop_id::SERVER_REFERENCE => {
                    let sr = pr.read_string()?;
                    set_once(
                        &mut pkt.server_reference,
                        sr,
                        "duplicate CONNACK server reference",
                    )?;
                }
                prop_id::AUTHENTICATION_METHOD => {
                    let m = pr.read_string()?;
                    set_once(&mut pkt.auth_method, m, "duplicate CONNACK auth method")?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    let d = pr.read_bytes()?;
                    set_once(&mut pkt.auth_data, d, "duplicate CONNACK auth data")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    pkt.user_properties.push((k, v));
                }
                prop_id::WILDCARD_SUBSCRIPTION_AVAILABLE => {
                    if seen_wildcard {
                        return Err(MqttCodecError::protocol_error(
                            "duplicate CONNACK wildcard available",
                        ));
                    }
                    seen_wildcard = true;
                    let v = pr.read_u8()?;
                    if v > 1 {
                        return Err(MqttCodecError::malformed("wildcard available must be 0/1"));
                    }
                    pkt.wildcard_subscription_available = v != 0;
                }
                prop_id::SUBSCRIPTION_IDENTIFIER_AVAILABLE => {
                    if seen_sub_id {
                        return Err(MqttCodecError::protocol_error(
                            "duplicate CONNACK sub id available",
                        ));
                    }
                    seen_sub_id = true;
                    let v = pr.read_u8()?;
                    if v > 1 {
                        return Err(MqttCodecError::malformed("sub id available must be 0/1"));
                    }
                    pkt.subscription_identifiers_available = v != 0;
                }
                prop_id::SHARED_SUBSCRIPTION_AVAILABLE => {
                    if seen_shared {
                        return Err(MqttCodecError::protocol_error(
                            "duplicate CONNACK shared sub available",
                        ));
                    }
                    seen_shared = true;
                    let v = pr.read_u8()?;
                    if v > 1 {
                        return Err(MqttCodecError::malformed(
                            "shared sub available must be 0/1",
                        ));
                    }
                    pkt.shared_subscription_available = v != 0;
                }
                prop_id::SERVER_KEEP_ALIVE => {
                    let ska = pr.read_u16()?;
                    set_once(
                        &mut pkt.server_keep_alive,
                        ska,
                        "duplicate CONNACK server keep alive",
                    )?;
                }
                _ => return Err(MqttCodecError::malformed("unknown CONNACK v5 property")),
            }
        }
    }
    r.ensure_exhausted("trailing bytes in CONNACK packet")?;
    Ok(pkt)
}

fn decode_publish(
    flags: u8,
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<PublishPacket, MqttCodecError> {
    let dup = (flags & 0x08) != 0;
    let qos = QoS::from_u8((flags >> 1) & 0x03)
        .ok_or(MqttCodecError::malformed("invalid PUBLISH QoS 3"))?;
    let retain = (flags & 0x01) != 0;
    if qos == QoS::AtMostOnce && dup {
        return Err(MqttCodecError::malformed(
            "DUP flag must be 0 for QoS 0 PUBLISH",
        ));
    }

    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let topic = r.read_string()?;
    let packet_id = if qos != QoS::AtMostOnce {
        let pid = r.read_u16()?;
        if pid == 0 {
            return Err(MqttCodecError::malformed("PUBLISH packet_id cannot be 0"));
        }
        Some(pid)
    } else {
        None
    };

    let mut properties = PublishProperties::default();
    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::PAYLOAD_FORMAT_INDICATOR => {
                    let pfi = pr.read_u8()?;
                    if pfi > 1 {
                        return Err(MqttCodecError::malformed(
                            "PUBLISH payload format indicator must be 0 or 1",
                        ));
                    }
                    set_once(
                        &mut properties.payload_format_indicator,
                        pfi,
                        "duplicate PUBLISH payload format indicator",
                    )?;
                }
                prop_id::MESSAGE_EXPIRY_INTERVAL => {
                    let exp = pr.read_u32()?;
                    set_once(
                        &mut properties.message_expiry_interval,
                        exp,
                        "duplicate PUBLISH message expiry interval",
                    )?;
                }
                prop_id::TOPIC_ALIAS => {
                    let alias = pr.read_u16()?;
                    set_once(&mut properties.topic_alias, alias, "duplicate topic alias")?;
                }
                prop_id::RESPONSE_TOPIC => {
                    let rt = pr.read_string()?;
                    validate_response_topic(&rt)?;
                    set_once(
                        &mut properties.response_topic,
                        rt,
                        "duplicate PUBLISH response topic",
                    )?;
                }
                prop_id::CORRELATION_DATA => {
                    let cd = pr.read_bytes()?;
                    set_once(
                        &mut properties.correlation_data,
                        cd,
                        "duplicate PUBLISH correlation data",
                    )?;
                }
                prop_id::SUBSCRIPTION_IDENTIFIER => {
                    let sub_id = pr.read_varint()? as u32;
                    if sub_id == 0 {
                        return Err(MqttCodecError::protocol_error(
                            "subscription identifier cannot be 0",
                        ));
                    }
                    properties.subscription_identifiers.push(sub_id);
                }
                prop_id::CONTENT_TYPE => {
                    let ct = pr.read_string()?;
                    set_once(
                        &mut properties.content_type,
                        ct,
                        "duplicate PUBLISH content type",
                    )?;
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    properties.user_properties.push((k, v));
                }
                _ => return Err(MqttCodecError::malformed("unknown PUBLISH v5 property")),
            }
        }
    }

    let payload = r.read_rest();
    Ok(PublishPacket {
        dup,
        qos,
        retain,
        topic,
        packet_id,
        payload,
        properties,
    })
}

fn decode_ack(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<AckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let packet_id = r.read_u16()?;
    if packet_id == 0 {
        return Err(MqttCodecError::malformed("ACK packet_id cannot be 0"));
    }
    let mut reason_string = None;
    let reason_code = if version == ProtocolVersion::V5 && r.remaining() > 0 {
        let rc = r.read_u8()?;
        if r.remaining() > 0 {
            let props_len = r.read_varint()?;
            let mut pr = r.read_slice_sub(props_len)?;
            while pr.remaining() > 0 {
                match pr.read_u8()? {
                    prop_id::REASON_STRING => {
                        let rs = pr.read_string()?;
                        set_once(&mut reason_string, rs, "duplicate ACK reason string")?;
                    }
                    prop_id::USER_PROPERTY => {
                        let _ = pr.read_string()?;
                        let _ = pr.read_string()?;
                    }
                    _ => return Err(MqttCodecError::malformed("unknown ACK v5 property")),
                }
            }
        }
        rc
    } else {
        0x00
    };
    r.ensure_exhausted("trailing bytes in ACK packet")?;
    Ok(AckPacket {
        packet_id,
        reason_code,
        reason_string,
    })
}

fn decode_subscribe(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<SubscribePacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let packet_id = r.read_u16()?;
    if packet_id == 0 {
        return Err(MqttCodecError::malformed("SUBSCRIBE packet_id cannot be 0"));
    }

    let mut subscription_identifier = None;
    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::SUBSCRIPTION_IDENTIFIER => {
                    let id = pr.read_varint()? as u32;
                    if id == 0 {
                        return Err(MqttCodecError::protocol_error(
                            "subscription identifier cannot be 0",
                        ));
                    }
                    set_once(
                        &mut subscription_identifier,
                        id,
                        "duplicate SUBSCRIBE subscription identifier",
                    )?;
                }
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::malformed("unknown SUBSCRIBE v5 property")),
            }
        }
    }

    let mut filters = Vec::new();
    while r.remaining() > 0 {
        let filter = r.read_string()?;
        let opts = r.read_u8()?;
        let max_qos =
            QoS::from_u8(opts & 0x03).ok_or(MqttCodecError::malformed("invalid SUBSCRIBE QoS"))?;
        let (no_local, retain_as_published, retain_handling) = if version == ProtocolVersion::V5 {
            if (opts & 0xC0) != 0 {
                return Err(MqttCodecError::malformed(
                    "SUBSCRIBE reserved option bits non-zero",
                ));
            }
            let rh = (opts >> 4) & 0x03;
            if rh > 2 {
                return Err(MqttCodecError::malformed("invalid retain handling option"));
            }
            ((opts & 0x04) != 0, (opts & 0x08) != 0, rh)
        } else {
            if (opts & 0xFC) != 0 {
                return Err(MqttCodecError::malformed(
                    "SUBSCRIBE v3.1.1 reserved bits non-zero",
                ));
            }
            (false, false, 0)
        };
        filters.push(SubscribeFilter {
            filter,
            max_qos,
            no_local,
            retain_as_published,
            retain_handling,
        });
    }
    if filters.is_empty() {
        return Err(MqttCodecError::protocol_error(
            "SUBSCRIBE must contain >= 1 filter",
        ));
    }

    Ok(SubscribePacket {
        packet_id,
        subscription_identifier,
        filters,
    })
}

fn decode_suback(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<SubAckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let packet_id = r.read_u16()?;
    let mut reason_string = None;
    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::REASON_STRING => {
                    let rs = pr.read_string()?;
                    set_once(&mut reason_string, rs, "duplicate SUBACK reason string")?;
                }
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::malformed("unknown SUBACK v5 property")),
            }
        }
    }
    let reason_codes = r.read_rest().to_vec();
    Ok(SubAckPacket {
        packet_id,
        reason_codes,
        reason_string,
    })
}

fn decode_unsubscribe(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<UnsubscribePacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let packet_id = r.read_u16()?;
    if packet_id == 0 {
        return Err(MqttCodecError::malformed(
            "UNSUBSCRIBE packet_id cannot be 0",
        ));
    }
    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::malformed("unknown UNSUBSCRIBE v5 property")),
            }
        }
    }
    let mut filters = Vec::new();
    while r.remaining() > 0 {
        filters.push(r.read_string()?);
    }
    if filters.is_empty() {
        return Err(MqttCodecError::protocol_error(
            "UNSUBSCRIBE must contain >= 1 filter",
        ));
    }
    Ok(UnsubscribePacket { packet_id, filters })
}

fn decode_unsuback(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<UnsubAckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let packet_id = r.read_u16()?;
    let mut reason_string = None;
    let reason_codes = if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::REASON_STRING => {
                    let rs = pr.read_string()?;
                    set_once(&mut reason_string, rs, "duplicate UNSUBACK reason string")?;
                }
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::malformed("unknown UNSUBACK v5 property")),
            }
        }
        r.read_rest().to_vec()
    } else {
        r.ensure_exhausted("trailing bytes in v3.1.1 UNSUBACK")?;
        Vec::new()
    };
    Ok(UnsubAckPacket {
        packet_id,
        reason_codes,
        reason_string,
    })
}

fn is_valid_disconnect_reason_code(rc: u8) -> bool {
    matches!(
        rc,
        reason::NORMAL_DISCONNECTION
            | reason::DISCONNECT_WITH_WILL
            | reason::UNSPECIFIED_ERROR
            | reason::MALFORMED_PACKET
            | reason::PROTOCOL_ERROR
            | reason::IMPLEMENTATION_SPECIFIC_ERROR
            | reason::NOT_AUTHORIZED
            | reason::SERVER_BUSY
            | reason::SERVER_SHUTTING_DOWN
            | reason::KEEP_ALIVE_TIMEOUT
            | reason::SESSION_TAKEN_OVER
            | reason::TOPIC_FILTER_INVALID
            | reason::TOPIC_NAME_INVALID
            | reason::RECEIVE_MAXIMUM_EXCEEDED
            | reason::TOPIC_ALIAS_INVALID
            | reason::PACKET_TOO_LARGE
            | reason::MESSAGE_RATE_TOO_HIGH
            | reason::QUOTA_EXCEEDED
            | reason::ADMINISTRATIVE_ACTION
            | reason::PAYLOAD_FORMAT_INVALID
            | reason::RETAIN_NOT_SUPPORTED
            | reason::QOS_NOT_SUPPORTED
            | reason::USE_ANOTHER_SERVER
            | reason::SERVER_MOVED
            | reason::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED
            | reason::CONNECTION_RATE_EXCEEDED
            | reason::MAXIMUM_CONNECT_TIME
            | reason::SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED
            | reason::WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED
    )
}

fn decode_disconnect(
    body: Bytes,
    version: ProtocolVersion,
    reject_disallowed_unicode: bool,
) -> Result<DisconnectPacket, MqttCodecError> {
    if version == ProtocolVersion::V311 {
        if !body.is_empty() {
            return Err(MqttCodecError::malformed(
                "v3.1.1 DISCONNECT must have empty body",
            ));
        }
        return Ok(DisconnectPacket::default());
    }
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let reason_code = if r.remaining() > 0 {
        let rc = r.read_u8()?;
        if !is_valid_disconnect_reason_code(rc) {
            return Err(MqttCodecError::malformed("invalid DISCONNECT reason code"));
        }
        rc
    } else {
        0x00
    };
    let mut session_expiry_interval = None;
    let mut reason_string = None;
    let mut server_reference = None;
    let mut user_properties = Vec::new();
    if r.remaining() > 0 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    let v = pr.read_u32()?;
                    set_once(
                        &mut session_expiry_interval,
                        v,
                        "duplicate DISCONNECT session expiry interval",
                    )?;
                }
                prop_id::REASON_STRING => {
                    let rs = pr.read_string()?;
                    set_once(&mut reason_string, rs, "duplicate DISCONNECT reason string")?;
                }
                prop_id::SERVER_REFERENCE => {
                    let sr = pr.read_string()?;
                    set_once(
                        &mut server_reference,
                        sr,
                        "duplicate DISCONNECT server reference",
                    )?;
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    user_properties.push((k, v));
                }
                _ => return Err(MqttCodecError::malformed("unknown DISCONNECT v5 property")),
            }
        }
    }
    r.ensure_exhausted("trailing bytes in DISCONNECT packet")?;
    Ok(DisconnectPacket {
        reason_code,
        session_expiry_interval,
        reason_string,
        server_reference,
        user_properties,
    })
}

fn decode_auth(body: Bytes, reject_disallowed_unicode: bool) -> Result<AuthPacket, MqttCodecError> {
    if body.is_empty() {
        return Ok(AuthPacket::default());
    }
    let mut r = SliceReader::new(body, reject_disallowed_unicode);
    let reason_code = r.read_u8()?;
    if !matches!(
        reason_code,
        reason::SUCCESS | reason::CONTINUE_AUTHENTICATION | reason::RE_AUTHENTICATE
    ) {
        return Err(MqttCodecError::malformed("invalid AUTH reason code"));
    }
    let mut auth_method = None;
    let mut auth_data = None;
    let mut reason_string = None;
    let mut user_properties = Vec::new();
    if r.remaining() > 0 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::AUTHENTICATION_METHOD => {
                    let m = pr.read_string()?;
                    set_once(&mut auth_method, m, "duplicate AUTH authentication method")?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    let d = pr.read_bytes()?;
                    set_once(&mut auth_data, d, "duplicate AUTH authentication data")?;
                }
                prop_id::REASON_STRING => {
                    let rs = pr.read_string()?;
                    set_once(&mut reason_string, rs, "duplicate AUTH reason string")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    user_properties.push((k, v));
                }
                _ => return Err(MqttCodecError::malformed("unknown AUTH v5 property")),
            }
        }
    }
    r.ensure_exhausted("trailing bytes in AUTH packet")?;
    Ok(AuthPacket {
        reason_code,
        auth_method,
        auth_data,
        reason_string,
        user_properties,
    })
}

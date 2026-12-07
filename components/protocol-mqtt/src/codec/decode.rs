//! Bounds-checked MQTT v3.1.1 and v5.0 packet decoder (zero panics on malformed input).

use bytes::Bytes;

use crate::codec::{
    AckPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError, Packet,
    ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket, SubscribeFilter,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, WillMessage, prop_id,
};

/// Peek an MQTT Variable Byte Integer (1..=4 bytes) from `src`.
///
/// Returns `Ok(None)` if more bytes are needed, `Ok(Some((value, bytes_consumed)))` if complete,
/// or `Err(Malformed)` if the varint exceeds 4 bytes / `268_435_455`.
pub fn peek_varint(src: &[u8]) -> Result<Option<(usize, usize)>, MqttCodecError> {
    let mut multiplier: usize = 1;
    let mut value: usize = 0;
    for (i, &byte) in src.iter().take(4).enumerate() {
        value += ((byte & 0x7F) as usize) * multiplier;
        if (byte & 0x80) == 0 {
            return Ok(Some((value, i + 1)));
        }
        if i == 3 {
            return Err(MqttCodecError::Malformed("variable byte integer > 4 bytes"));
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
    let fixed = frame[0];
    let packet_type = fixed >> 4;
    let flags = fixed & 0x0F;
    let body = frame.slice(body_offset..);

    match packet_type {
        1 => {
            if flags != 0 {
                return Err(MqttCodecError::Malformed("CONNECT reserved flags non-zero"));
            }
            decode_connect(body).map(Packet::Connect)
        }
        2 => {
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_connack(body, ver).map(Packet::ConnAck)
        }
        3 => {
            let ver = version.ok_or(MqttCodecError::Malformed("PUBLISH before CONNECT"))?;
            decode_publish(flags, body, ver).map(Packet::Publish)
        }
        4 => {
            if flags != 0 {
                return Err(MqttCodecError::Malformed("PUBACK reserved flags non-zero"));
            }
            let ver = version.ok_or(MqttCodecError::Malformed("PUBACK before CONNECT"))?;
            decode_ack(body, ver).map(Packet::PubAck)
        }
        5 => {
            if flags != 0 {
                return Err(MqttCodecError::Malformed("PUBREC reserved flags non-zero"));
            }
            let ver = version.ok_or(MqttCodecError::Malformed("PUBREC before CONNECT"))?;
            decode_ack(body, ver).map(Packet::PubRec)
        }
        6 => {
            if flags != 0x02 {
                return Err(MqttCodecError::Malformed("PUBREL fixed flags must be 0x02"));
            }
            let ver = version.ok_or(MqttCodecError::Malformed("PUBREL before CONNECT"))?;
            decode_ack(body, ver).map(Packet::PubRel)
        }
        7 => {
            if flags != 0 {
                return Err(MqttCodecError::Malformed("PUBCOMP reserved flags non-zero"));
            }
            let ver = version.ok_or(MqttCodecError::Malformed("PUBCOMP before CONNECT"))?;
            decode_ack(body, ver).map(Packet::PubComp)
        }
        8 => {
            if flags != 0x02 {
                return Err(MqttCodecError::Malformed(
                    "SUBSCRIBE fixed flags must be 0x02",
                ));
            }
            let ver = version.ok_or(MqttCodecError::Malformed("SUBSCRIBE before CONNECT"))?;
            decode_subscribe(body, ver).map(Packet::Subscribe)
        }
        9 => {
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_suback(body, ver).map(Packet::SubAck)
        }
        10 => {
            if flags != 0x02 {
                return Err(MqttCodecError::Malformed(
                    "UNSUBSCRIBE fixed flags must be 0x02",
                ));
            }
            let ver = version.ok_or(MqttCodecError::Malformed("UNSUBSCRIBE before CONNECT"))?;
            decode_unsubscribe(body, ver).map(Packet::Unsubscribe)
        }
        11 => {
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_unsuback(body, ver).map(Packet::UnsubAck)
        }
        12 => {
            if flags != 0 || !body.is_empty() {
                return Err(MqttCodecError::Malformed("invalid PINGREQ"));
            }
            Ok(Packet::PingReq)
        }
        13 => {
            if flags != 0 || !body.is_empty() {
                return Err(MqttCodecError::Malformed("invalid PINGRESP"));
            }
            Ok(Packet::PingResp)
        }
        14 => {
            if flags != 0 {
                return Err(MqttCodecError::Malformed(
                    "DISCONNECT reserved flags non-zero",
                ));
            }
            let ver = version.unwrap_or(ProtocolVersion::V311);
            decode_disconnect(body, ver).map(Packet::Disconnect)
        }
        15 => {
            let rc = body.first().copied().unwrap_or(0x00);
            Ok(Packet::Auth { reason_code: rc })
        }
        _ => Err(MqttCodecError::Malformed(
            "unknown MQTT control packet type",
        )),
    }
}

struct SliceReader {
    buf: Bytes,
    pos: usize,
}

impl SliceReader {
    fn new(buf: Bytes) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_u8(&mut self) -> Result<u8, MqttCodecError> {
        if self.remaining() < 1 {
            return Err(MqttCodecError::Malformed("unexpected EOF reading u8"));
        }
        let v = self.buf[self.pos];
        self.pos += 1;
        Ok(v)
    }

    fn read_u16(&mut self) -> Result<u16, MqttCodecError> {
        if self.remaining() < 2 {
            return Err(MqttCodecError::Malformed("unexpected EOF reading u16"));
        }
        let v = u16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
        self.pos += 2;
        Ok(v)
    }

    fn read_u32(&mut self) -> Result<u32, MqttCodecError> {
        if self.remaining() < 4 {
            return Err(MqttCodecError::Malformed("unexpected EOF reading u32"));
        }
        let v = u32::from_be_bytes(self.buf[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        Ok(v)
    }

    fn read_varint(&mut self) -> Result<usize, MqttCodecError> {
        let Some((val, consumed)) = peek_varint(&self.buf[self.pos..])? else {
            return Err(MqttCodecError::Malformed("unexpected EOF reading varint"));
        };
        self.pos += consumed;
        Ok(val)
    }

    fn read_bytes(&mut self) -> Result<Bytes, MqttCodecError> {
        let len = self.read_u16()? as usize;
        if self.remaining() < len {
            return Err(MqttCodecError::Malformed(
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
            .map_err(|_| MqttCodecError::Malformed("invalid UTF-8 string"))?;
        if s.contains('\0') {
            return Err(MqttCodecError::Malformed("UTF-8 string contains NUL"));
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
            return Err(MqttCodecError::Malformed(
                "properties length exceeds remaining packet",
            ));
        }
        let sub = self.buf.slice(self.pos..self.pos + len);
        self.pos += len;
        Ok(SliceReader::new(sub))
    }
}

fn decode_connect(body: Bytes) -> Result<ConnectPacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let proto_name = r.read_string()?;
    if proto_name != "MQTT" {
        return Err(MqttCodecError::Malformed("invalid protocol name"));
    }
    let level = r.read_u8()?;
    let version = ProtocolVersion::from_level(level)
        .ok_or(MqttCodecError::UnsupportedProtocolVersion(level))?;

    let connect_flags = r.read_u8()?;
    if (connect_flags & 0x01) != 0 {
        return Err(MqttCodecError::Malformed(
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
        return Err(MqttCodecError::Malformed(
            "v3.1.1 password flag set without username flag",
        ));
    }

    let will_qos = if will_flag {
        QoS::from_u8(will_qos_raw).ok_or(MqttCodecError::Malformed("invalid will QoS"))?
    } else {
        if will_qos_raw != 0 || will_retain {
            return Err(MqttCodecError::Malformed(
                "will QoS/retain must be 0 when will flag is 0",
            ));
        }
        QoS::AtMostOnce
    };

    let keep_alive = r.read_u16()?;

    let mut session_expiry_interval: u32 = match version {
        ProtocolVersion::V311 => {
            if clean_start {
                0
            } else {
                u32::MAX
            }
        }
        ProtocolVersion::V5 => 0,
    };
    let mut receive_maximum = None;
    let mut maximum_packet_size = None;
    let mut topic_alias_maximum = 0u16;
    let mut request_problem_information: Option<bool> = None;
    let mut user_properties = Vec::new();

    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            let pid = pr.read_u8()?;
            match pid {
                prop_id::SESSION_EXPIRY_INTERVAL => session_expiry_interval = pr.read_u32()?,
                prop_id::RECEIVE_MAXIMUM => {
                    let rm = pr.read_u16()?;
                    if rm == 0 {
                        return Err(MqttCodecError::Malformed("receive maximum cannot be 0"));
                    }
                    receive_maximum = Some(rm);
                }
                prop_id::MAXIMUM_PACKET_SIZE => {
                    let mp = pr.read_u32()?;
                    if mp == 0 {
                        return Err(MqttCodecError::Malformed("maximum packet size cannot be 0"));
                    }
                    maximum_packet_size = Some(mp);
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => topic_alias_maximum = pr.read_u16()?,
                prop_id::REQUEST_PROBLEM_INFORMATION => {
                    if request_problem_information.is_some() {
                        return Err(MqttCodecError::Malformed(
                            "duplicate request problem information property",
                        ));
                    }
                    let v = pr.read_u8()?;
                    match v {
                        0 => request_problem_information = Some(false),
                        1 => request_problem_information = Some(true),
                        _ => {
                            return Err(MqttCodecError::Malformed(
                                "request problem information must be 0 or 1",
                            ));
                        }
                    }
                }
                prop_id::REQUEST_RESPONSE_INFORMATION => {
                    let v = pr.read_u8()?;
                    if v > 1 {
                        return Err(MqttCodecError::Malformed(
                            "request response information must be 0 or 1",
                        ));
                    }
                }
                prop_id::AUTHENTICATION_METHOD => {
                    let _ = pr.read_string()?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    let _ = pr.read_bytes()?;
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    user_properties.push((k, v));
                }
                _ => return Err(MqttCodecError::Malformed("unknown CONNECT v5 property")),
            }
        }
    }

    let client_id = r.read_string()?;

    let will = if will_flag {
        let mut delay_interval_secs = 0u32;
        let mut message_expiry_interval_secs = None;
        let mut payload_format_indicator = None;
        let mut content_type = None;
        let mut response_topic = None;
        let mut correlation_data = None;
        let mut will_user_props = Vec::new();

        if version == ProtocolVersion::V5 {
            let wp_len = r.read_varint()?;
            let mut wr = r.read_slice_sub(wp_len)?;
            while wr.remaining() > 0 {
                let pid = wr.read_u8()?;
                match pid {
                    prop_id::WILL_DELAY_INTERVAL => delay_interval_secs = wr.read_u32()?,
                    prop_id::PAYLOAD_FORMAT_INDICATOR => {
                        payload_format_indicator = Some(wr.read_u8()?)
                    }
                    prop_id::MESSAGE_EXPIRY_INTERVAL => {
                        message_expiry_interval_secs = Some(wr.read_u32()?)
                    }
                    prop_id::CONTENT_TYPE => content_type = Some(wr.read_string()?),
                    prop_id::RESPONSE_TOPIC => response_topic = Some(wr.read_string()?),
                    prop_id::CORRELATION_DATA => correlation_data = Some(wr.read_bytes()?),
                    prop_id::USER_PROPERTY => {
                        let k = wr.read_string()?;
                        let v = wr.read_string()?;
                        will_user_props.push((k, v));
                    }
                    _ => return Err(MqttCodecError::Malformed("unknown Will v5 property")),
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
            delay_interval_secs,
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
        topic_alias_maximum,
        request_problem_information: request_problem_information.unwrap_or(true),
        user_properties,
    })
}

fn decode_connack(body: Bytes, version: ProtocolVersion) -> Result<ConnAckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let ack_flags = r.read_u8()?;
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
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    pkt.session_expiry_interval = Some(pr.read_u32()?)
                }
                prop_id::RECEIVE_MAXIMUM => pkt.receive_maximum = Some(pr.read_u16()?),
                prop_id::MAXIMUM_QOS => {
                    let _ = pr.read_u8()?;
                }
                prop_id::RETAIN_AVAILABLE => pkt.retain_available = pr.read_u8()? != 0,
                prop_id::MAXIMUM_PACKET_SIZE => pkt.maximum_packet_size = Some(pr.read_u32()?),
                prop_id::ASSIGNED_CLIENT_IDENTIFIER => {
                    pkt.assigned_client_id = Some(pr.read_string()?)
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => pkt.topic_alias_maximum = Some(pr.read_u16()?),
                prop_id::REASON_STRING => pkt.reason_string = Some(pr.read_string()?),
                prop_id::RESPONSE_INFORMATION
                | prop_id::SERVER_REFERENCE
                | prop_id::AUTHENTICATION_METHOD => {
                    let _ = pr.read_string()?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    let _ = pr.read_bytes()?;
                }
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                prop_id::WILDCARD_SUBSCRIPTION_AVAILABLE => {
                    pkt.wildcard_subscription_available = pr.read_u8()? != 0;
                }
                prop_id::SUBSCRIPTION_IDENTIFIER_AVAILABLE => {
                    pkt.subscription_identifiers_available = pr.read_u8()? != 0;
                }
                prop_id::SHARED_SUBSCRIPTION_AVAILABLE => {
                    pkt.shared_subscription_available = pr.read_u8()? != 0;
                }
                prop_id::SERVER_KEEP_ALIVE => {
                    let _ = pr.read_u16()?;
                }
                _ => return Err(MqttCodecError::Malformed("unknown CONNACK v5 property")),
            }
        }
    }
    Ok(pkt)
}

fn decode_publish(
    flags: u8,
    body: Bytes,
    version: ProtocolVersion,
) -> Result<PublishPacket, MqttCodecError> {
    let dup = (flags & 0x08) != 0;
    let qos = QoS::from_u8((flags >> 1) & 0x03)
        .ok_or(MqttCodecError::Malformed("invalid PUBLISH QoS 3"))?;
    let retain = (flags & 0x01) != 0;
    if qos == QoS::AtMostOnce && dup {
        return Err(MqttCodecError::Malformed(
            "DUP flag must be 0 for QoS 0 PUBLISH",
        ));
    }

    let mut r = SliceReader::new(body);
    let topic = r.read_string()?;
    let packet_id = if qos != QoS::AtMostOnce {
        let pid = r.read_u16()?;
        if pid == 0 {
            return Err(MqttCodecError::Malformed("PUBLISH packet_id cannot be 0"));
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
                    properties.payload_format_indicator = Some(pr.read_u8()?);
                }
                prop_id::MESSAGE_EXPIRY_INTERVAL => {
                    properties.message_expiry_interval = Some(pr.read_u32()?);
                }
                prop_id::TOPIC_ALIAS => {
                    properties.topic_alias = Some(pr.read_u16()?);
                }
                prop_id::RESPONSE_TOPIC => {
                    properties.response_topic = Some(pr.read_string()?);
                }
                prop_id::CORRELATION_DATA => {
                    properties.correlation_data = Some(pr.read_bytes()?);
                }
                prop_id::SUBSCRIPTION_IDENTIFIER => {
                    let sub_id = pr.read_varint()? as u32;
                    if sub_id == 0 {
                        return Err(MqttCodecError::Malformed(
                            "subscription identifier cannot be 0",
                        ));
                    }
                    properties.subscription_identifiers.push(sub_id);
                }
                prop_id::CONTENT_TYPE => {
                    properties.content_type = Some(pr.read_string()?);
                }
                prop_id::USER_PROPERTY => {
                    let k = pr.read_string()?;
                    let v = pr.read_string()?;
                    properties.user_properties.push((k, v));
                }
                _ => return Err(MqttCodecError::Malformed("unknown PUBLISH v5 property")),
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

fn decode_ack(body: Bytes, version: ProtocolVersion) -> Result<AckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let packet_id = r.read_u16()?;
    if packet_id == 0 {
        return Err(MqttCodecError::Malformed("ACK packet_id cannot be 0"));
    }
    let mut reason_string = None;
    let reason_code = if version == ProtocolVersion::V5 && r.remaining() > 0 {
        let rc = r.read_u8()?;
        if r.remaining() > 0 {
            let props_len = r.read_varint()?;
            let mut pr = r.read_slice_sub(props_len)?;
            while pr.remaining() > 0 {
                match pr.read_u8()? {
                    prop_id::REASON_STRING => reason_string = Some(pr.read_string()?),
                    prop_id::USER_PROPERTY => {
                        let _ = pr.read_string()?;
                        let _ = pr.read_string()?;
                    }
                    _ => return Err(MqttCodecError::Malformed("unknown ACK v5 property")),
                }
            }
        }
        rc
    } else {
        0x00
    };
    Ok(AckPacket {
        packet_id,
        reason_code,
        reason_string,
    })
}

fn decode_subscribe(
    body: Bytes,
    version: ProtocolVersion,
) -> Result<SubscribePacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let packet_id = r.read_u16()?;
    if packet_id == 0 {
        return Err(MqttCodecError::Malformed("SUBSCRIBE packet_id cannot be 0"));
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
                        return Err(MqttCodecError::Malformed(
                            "subscription identifier cannot be 0",
                        ));
                    }
                    subscription_identifier = Some(id);
                }
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::Malformed("unknown SUBSCRIBE v5 property")),
            }
        }
    }

    let mut filters = Vec::new();
    while r.remaining() > 0 {
        let filter = r.read_string()?;
        let opts = r.read_u8()?;
        let max_qos =
            QoS::from_u8(opts & 0x03).ok_or(MqttCodecError::Malformed("invalid SUBSCRIBE QoS"))?;
        let (no_local, retain_as_published, retain_handling) = if version == ProtocolVersion::V5 {
            if (opts & 0xC0) != 0 {
                return Err(MqttCodecError::Malformed(
                    "SUBSCRIBE reserved option bits non-zero",
                ));
            }
            let rh = (opts >> 4) & 0x03;
            if rh > 2 {
                return Err(MqttCodecError::Malformed("invalid retain handling option"));
            }
            ((opts & 0x04) != 0, (opts & 0x08) != 0, rh)
        } else {
            if (opts & 0xFC) != 0 {
                return Err(MqttCodecError::Malformed(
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
        return Err(MqttCodecError::Malformed(
            "SUBSCRIBE must contain >= 1 filter",
        ));
    }

    Ok(SubscribePacket {
        packet_id,
        subscription_identifier,
        filters,
    })
}

fn decode_suback(body: Bytes, version: ProtocolVersion) -> Result<SubAckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let packet_id = r.read_u16()?;
    let mut reason_string = None;
    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::REASON_STRING => reason_string = Some(pr.read_string()?),
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::Malformed("unknown SUBACK v5 property")),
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
) -> Result<UnsubscribePacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let packet_id = r.read_u16()?;
    if packet_id == 0 {
        return Err(MqttCodecError::Malformed(
            "UNSUBSCRIBE packet_id cannot be 0",
        ));
    }
    if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let _ = r.read_slice_sub(props_len)?;
    }
    let mut filters = Vec::new();
    while r.remaining() > 0 {
        filters.push(r.read_string()?);
    }
    if filters.is_empty() {
        return Err(MqttCodecError::Malformed(
            "UNSUBSCRIBE must contain >= 1 filter",
        ));
    }
    Ok(UnsubscribePacket { packet_id, filters })
}

fn decode_unsuback(
    body: Bytes,
    version: ProtocolVersion,
) -> Result<UnsubAckPacket, MqttCodecError> {
    let mut r = SliceReader::new(body);
    let packet_id = r.read_u16()?;
    let mut reason_string = None;
    let reason_codes = if version == ProtocolVersion::V5 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::REASON_STRING => reason_string = Some(pr.read_string()?),
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::Malformed("unknown UNSUBACK v5 property")),
            }
        }
        r.read_rest().to_vec()
    } else {
        Vec::new()
    };
    Ok(UnsubAckPacket {
        packet_id,
        reason_codes,
        reason_string,
    })
}

fn decode_disconnect(
    body: Bytes,
    version: ProtocolVersion,
) -> Result<DisconnectPacket, MqttCodecError> {
    if version == ProtocolVersion::V311 {
        if !body.is_empty() {
            return Err(MqttCodecError::Malformed(
                "v3.1.1 DISCONNECT must have empty body",
            ));
        }
        return Ok(DisconnectPacket::default());
    }
    let mut r = SliceReader::new(body);
    let reason_code = if r.remaining() > 0 {
        r.read_u8()?
    } else {
        0x00
    };
    let mut session_expiry_interval = None;
    let mut reason_string = None;
    if r.remaining() > 0 {
        let props_len = r.read_varint()?;
        let mut pr = r.read_slice_sub(props_len)?;
        while pr.remaining() > 0 {
            match pr.read_u8()? {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    session_expiry_interval = Some(pr.read_u32()?);
                }
                prop_id::REASON_STRING => {
                    reason_string = Some(pr.read_string()?);
                }
                prop_id::SERVER_REFERENCE => {
                    let _ = pr.read_string()?;
                }
                prop_id::USER_PROPERTY => {
                    let _ = pr.read_string()?;
                    let _ = pr.read_string()?;
                }
                _ => return Err(MqttCodecError::Malformed("unknown DISCONNECT v5 property")),
            }
        }
    }
    Ok(DisconnectPacket {
        reason_code,
        session_expiry_interval,
        reason_string,
    })
}

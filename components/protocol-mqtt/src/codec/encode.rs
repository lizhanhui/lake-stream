//! MQTT v3.1.1 and v5.0 wire packet encoder.

use bytes::{BufMut, BytesMut};

use crate::codec::{
    AckPacket, AuthPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, Packet, ProtocolVersion,
    PublishPacket, QoS, SubAckPacket, SubscribePacket, UnsubAckPacket, UnsubscribePacket, prop_id,
};

/// Encode one MQTT Variable Byte Integer (`0..=268_435_455`).
pub fn write_varint(mut val: usize, dst: &mut BytesMut) {
    loop {
        let mut byte = (val & 0x7F) as u8;
        val >>= 7;
        if val > 0 {
            byte |= 0x80;
        }
        dst.put_u8(byte);
        if val == 0 {
            break;
        }
    }
}

fn write_str(s: &str, dst: &mut BytesMut) {
    dst.put_u16(s.len() as u16);
    dst.extend_from_slice(s.as_bytes());
}

fn write_bytes(b: &[u8], dst: &mut BytesMut) {
    dst.put_u16(b.len() as u16);
    dst.extend_from_slice(b);
}

fn finish_frame(fixed_header: u8, body: &BytesMut, dst: &mut BytesMut) {
    dst.put_u8(fixed_header);
    write_varint(body.len(), dst);
    dst.extend_from_slice(body);
}

/// Encode `packet` into `dst` according to `version`.
pub fn encode_packet(version: ProtocolVersion, packet: &Packet, dst: &mut BytesMut) {
    match packet {
        Packet::Connect(c) => encode_connect(c, dst),
        Packet::ConnAck(c) => encode_connack(version, c, dst),
        Packet::Publish(p) => encode_publish(version, p, dst),
        Packet::PubAck(a) => encode_ack(0x40, version, a, dst),
        Packet::PubRec(a) => encode_ack(0x50, version, a, dst),
        Packet::PubRel(a) => encode_ack(0x62, version, a, dst),
        Packet::PubComp(a) => encode_ack(0x70, version, a, dst),
        Packet::Subscribe(s) => encode_subscribe(version, s, dst),
        Packet::SubAck(s) => encode_suback(version, s, dst),
        Packet::Unsubscribe(u) => encode_unsubscribe(version, u, dst),
        Packet::UnsubAck(u) => encode_unsuback(version, u, dst),
        Packet::PingReq => {
            dst.put_u8(0xC0);
            dst.put_u8(0x00);
        }
        Packet::PingResp => {
            dst.put_u8(0xD0);
            dst.put_u8(0x00);
        }
        Packet::Disconnect(d) => encode_disconnect(version, d, dst),
        Packet::Auth(a) => encode_auth(a, dst),
    }
}

fn encode_connect(c: &ConnectPacket, dst: &mut BytesMut) {
    let mut body = BytesMut::with_capacity(64);
    write_str("MQTT", &mut body);
    body.put_u8(c.version as u8);

    let mut flags = 0u8;
    if c.clean_start {
        flags |= 0x02;
    }
    if let Some(ref w) = c.will {
        flags |= 0x04;
        flags |= (w.qos as u8) << 3;
        if w.retain {
            flags |= 0x20;
        }
    }
    if c.password.is_some() {
        flags |= 0x40;
    }
    if c.username.is_some() {
        flags |= 0x80;
    }
    body.put_u8(flags);
    body.put_u16(c.keep_alive);

    if c.version == ProtocolVersion::V5 {
        let mut props = BytesMut::new();
        if c.session_expiry_interval > 0 {
            props.put_u8(prop_id::SESSION_EXPIRY_INTERVAL);
            props.put_u32(c.session_expiry_interval);
        }
        if let Some(rm) = c.receive_maximum {
            props.put_u8(prop_id::RECEIVE_MAXIMUM);
            props.put_u16(rm);
        }
        if let Some(mp) = c.maximum_packet_size {
            props.put_u8(prop_id::MAXIMUM_PACKET_SIZE);
            props.put_u32(mp);
        }
        if c.topic_alias_maximum > 0 {
            props.put_u8(prop_id::TOPIC_ALIAS_MAXIMUM);
            props.put_u16(c.topic_alias_maximum);
        }
        if c.request_response_information {
            props.put_u8(prop_id::REQUEST_RESPONSE_INFORMATION);
            props.put_u8(1);
        }
        if !c.request_problem_information {
            props.put_u8(prop_id::REQUEST_PROBLEM_INFORMATION);
            props.put_u8(0);
        }
        if let Some(ref m) = c.auth_method {
            props.put_u8(prop_id::AUTHENTICATION_METHOD);
            write_str(m, &mut props);
        }
        if let Some(ref d) = c.auth_data {
            props.put_u8(prop_id::AUTHENTICATION_DATA);
            write_bytes(d, &mut props);
        }
        for (k, v) in &c.user_properties {
            props.put_u8(prop_id::USER_PROPERTY);
            write_str(k, &mut props);
            write_str(v, &mut props);
        }
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
    }

    write_str(&c.client_id, &mut body);

    if let Some(ref w) = c.will {
        if c.version == ProtocolVersion::V5 {
            let mut wp = BytesMut::new();
            if w.delay_interval_secs > 0 {
                wp.put_u8(prop_id::WILL_DELAY_INTERVAL);
                wp.put_u32(w.delay_interval_secs);
            }
            if let Some(pfi) = w.payload_format_indicator {
                wp.put_u8(prop_id::PAYLOAD_FORMAT_INDICATOR);
                wp.put_u8(pfi);
            }
            if let Some(exp) = w.message_expiry_interval_secs {
                wp.put_u8(prop_id::MESSAGE_EXPIRY_INTERVAL);
                wp.put_u32(exp);
            }
            if let Some(ref ct) = w.content_type {
                wp.put_u8(prop_id::CONTENT_TYPE);
                write_str(ct, &mut wp);
            }
            if let Some(ref rt) = w.response_topic {
                wp.put_u8(prop_id::RESPONSE_TOPIC);
                write_str(rt, &mut wp);
            }
            if let Some(ref cd) = w.correlation_data {
                wp.put_u8(prop_id::CORRELATION_DATA);
                write_bytes(cd, &mut wp);
            }
            for (k, v) in &w.user_properties {
                wp.put_u8(prop_id::USER_PROPERTY);
                write_str(k, &mut wp);
                write_str(v, &mut wp);
            }
            write_varint(wp.len(), &mut body);
            body.extend_from_slice(&wp);
        }
        write_str(&w.topic, &mut body);
        write_bytes(&w.payload, &mut body);
    }

    if let Some(ref u) = c.username {
        write_str(u, &mut body);
    }
    if let Some(ref p) = c.password {
        write_bytes(p, &mut body);
    }

    finish_frame(0x10, &body, dst);
}

fn encode_connack(version: ProtocolVersion, c: &ConnAckPacket, dst: &mut BytesMut) {
    let mut body = BytesMut::with_capacity(48);
    body.put_u8(u8::from(c.session_present));
    body.put_u8(c.reason_code);
    if version == ProtocolVersion::V5 {
        let mut props = BytesMut::new();
        if let Some(exp) = c.session_expiry_interval {
            props.put_u8(prop_id::SESSION_EXPIRY_INTERVAL);
            props.put_u32(exp);
        }
        if let Some(rm) = c.receive_maximum {
            props.put_u8(prop_id::RECEIVE_MAXIMUM);
            props.put_u16(rm);
        }
        // §3.2.2.3.4: Maximum QoS is only encoded when < 2 (omitted implies QoS 2).
        if let Some(mq) = c.maximum_qos
            && mq < 2
        {
            props.put_u8(prop_id::MAXIMUM_QOS);
            props.put_u8(mq);
        }
        if let Some(mp) = c.maximum_packet_size {
            props.put_u8(prop_id::MAXIMUM_PACKET_SIZE);
            props.put_u32(mp);
        }
        if let Some(ref cid) = c.assigned_client_id {
            props.put_u8(prop_id::ASSIGNED_CLIENT_IDENTIFIER);
            write_str(cid, &mut props);
        }
        if let Some(tam) = c.topic_alias_maximum {
            props.put_u8(prop_id::TOPIC_ALIAS_MAXIMUM);
            props.put_u16(tam);
        }
        if let Some(ska) = c.server_keep_alive {
            props.put_u8(prop_id::SERVER_KEEP_ALIVE);
            props.put_u16(ska);
        }
        if let Some(ref ri) = c.response_information {
            props.put_u8(prop_id::RESPONSE_INFORMATION);
            write_str(ri, &mut props);
        }
        if let Some(ref sr) = c.server_reference {
            props.put_u8(prop_id::SERVER_REFERENCE);
            write_str(sr, &mut props);
        }
        if let Some(ref am) = c.auth_method {
            props.put_u8(prop_id::AUTHENTICATION_METHOD);
            write_str(am, &mut props);
        }
        if let Some(ref ad) = c.auth_data {
            props.put_u8(prop_id::AUTHENTICATION_DATA);
            write_bytes(ad, &mut props);
        }
        if let Some(ref rs) = c.reason_string
            && !rs.is_empty()
        {
            props.put_u8(prop_id::REASON_STRING);
            write_str(rs, &mut props);
        }
        for (k, v) in &c.user_properties {
            props.put_u8(prop_id::USER_PROPERTY);
            write_str(k, &mut props);
            write_str(v, &mut props);
        }
        props.put_u8(prop_id::RETAIN_AVAILABLE);
        props.put_u8(u8::from(c.retain_available));
        props.put_u8(prop_id::WILDCARD_SUBSCRIPTION_AVAILABLE);
        props.put_u8(u8::from(c.wildcard_subscription_available));
        props.put_u8(prop_id::SUBSCRIPTION_IDENTIFIER_AVAILABLE);
        props.put_u8(u8::from(c.subscription_identifiers_available));
        props.put_u8(prop_id::SHARED_SUBSCRIPTION_AVAILABLE);
        props.put_u8(u8::from(c.shared_subscription_available));
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
    }
    finish_frame(0x20, &body, dst);
}

fn encode_publish(version: ProtocolVersion, p: &PublishPacket, dst: &mut BytesMut) {
    let mut flags = (p.qos as u8) << 1;
    if p.dup && p.qos != QoS::AtMostOnce {
        flags |= 0x08;
    }
    if p.retain {
        flags |= 0x01;
    }
    let fixed = 0x30 | flags;

    let mut body = BytesMut::with_capacity(p.topic.len() + p.payload.len() + 32);
    write_str(&p.topic, &mut body);
    if p.qos != QoS::AtMostOnce {
        body.put_u16(p.packet_id.unwrap_or(1));
    }
    if version == ProtocolVersion::V5 {
        let mut props = BytesMut::new();
        if let Some(pfi) = p.properties.payload_format_indicator {
            props.put_u8(prop_id::PAYLOAD_FORMAT_INDICATOR);
            props.put_u8(pfi);
        }
        if let Some(exp) = p.properties.message_expiry_interval {
            props.put_u8(prop_id::MESSAGE_EXPIRY_INTERVAL);
            props.put_u32(exp);
        }
        if let Some(alias) = p.properties.topic_alias {
            props.put_u8(prop_id::TOPIC_ALIAS);
            props.put_u16(alias);
        }
        if let Some(ref rt) = p.properties.response_topic {
            props.put_u8(prop_id::RESPONSE_TOPIC);
            write_str(rt, &mut props);
        }
        if let Some(ref cd) = p.properties.correlation_data {
            props.put_u8(prop_id::CORRELATION_DATA);
            write_bytes(cd, &mut props);
        }
        for &sub_id in &p.properties.subscription_identifiers {
            props.put_u8(prop_id::SUBSCRIPTION_IDENTIFIER);
            write_varint(sub_id as usize, &mut props);
        }
        if let Some(ref ct) = p.properties.content_type {
            props.put_u8(prop_id::CONTENT_TYPE);
            write_str(ct, &mut props);
        }
        for (k, v) in &p.properties.user_properties {
            props.put_u8(prop_id::USER_PROPERTY);
            write_str(k, &mut props);
            write_str(v, &mut props);
        }
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
    }
    body.extend_from_slice(&p.payload);
    finish_frame(fixed, &body, dst);
}

fn encode_ack(fixed: u8, version: ProtocolVersion, a: &AckPacket, dst: &mut BytesMut) {
    let has_reason_str = a.reason_string.as_deref().is_some_and(|s| !s.is_empty());
    if version == ProtocolVersion::V5 && (a.reason_code != 0x00 || has_reason_str) {
        let mut body = BytesMut::with_capacity(8);
        body.put_u16(a.packet_id);
        body.put_u8(a.reason_code);
        let mut props = BytesMut::new();
        if let Some(ref rs) = a.reason_string
            && !rs.is_empty()
        {
            props.put_u8(prop_id::REASON_STRING);
            write_str(rs, &mut props);
        }
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
        finish_frame(fixed, &body, dst);
    } else {
        dst.put_u8(fixed);
        dst.put_u8(2);
        dst.put_u16(a.packet_id);
    }
}

fn encode_subscribe(version: ProtocolVersion, s: &SubscribePacket, dst: &mut BytesMut) {
    let mut body = BytesMut::with_capacity(64);
    body.put_u16(s.packet_id);
    if version == ProtocolVersion::V5 {
        let mut props = BytesMut::new();
        if let Some(id) = s.subscription_identifier {
            props.put_u8(prop_id::SUBSCRIPTION_IDENTIFIER);
            write_varint(id as usize, &mut props);
        }
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
    }
    for f in &s.filters {
        write_str(&f.filter, &mut body);
        let mut opts = f.max_qos as u8;
        if version == ProtocolVersion::V5 {
            if f.no_local {
                opts |= 0x04;
            }
            if f.retain_as_published {
                opts |= 0x08;
            }
            opts |= (f.retain_handling & 0x03) << 4;
        }
        body.put_u8(opts);
    }
    finish_frame(0x82, &body, dst);
}

fn encode_suback(version: ProtocolVersion, s: &SubAckPacket, dst: &mut BytesMut) {
    let mut body = BytesMut::with_capacity(4 + s.reason_codes.len());
    body.put_u16(s.packet_id);
    if version == ProtocolVersion::V5 {
        let mut props = BytesMut::new();
        if let Some(ref rs) = s.reason_string
            && !rs.is_empty()
        {
            props.put_u8(prop_id::REASON_STRING);
            write_str(rs, &mut props);
        }
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
    }
    body.extend_from_slice(&s.reason_codes);
    finish_frame(0x90, &body, dst);
}

fn encode_unsubscribe(version: ProtocolVersion, u: &UnsubscribePacket, dst: &mut BytesMut) {
    let mut body = BytesMut::with_capacity(32);
    body.put_u16(u.packet_id);
    if version == ProtocolVersion::V5 {
        body.put_u8(0);
    }
    for f in &u.filters {
        write_str(f, &mut body);
    }
    finish_frame(0xA2, &body, dst);
}

fn encode_unsuback(version: ProtocolVersion, u: &UnsubAckPacket, dst: &mut BytesMut) {
    let mut body = BytesMut::with_capacity(4 + u.reason_codes.len());
    body.put_u16(u.packet_id);
    if version == ProtocolVersion::V5 {
        let mut props = BytesMut::new();
        if let Some(ref rs) = u.reason_string
            && !rs.is_empty()
        {
            props.put_u8(prop_id::REASON_STRING);
            write_str(rs, &mut props);
        }
        write_varint(props.len(), &mut body);
        body.extend_from_slice(&props);
        body.extend_from_slice(&u.reason_codes);
    }
    finish_frame(0xB0, &body, dst);
}

fn encode_disconnect(version: ProtocolVersion, d: &DisconnectPacket, dst: &mut BytesMut) {
    if version == ProtocolVersion::V311 {
        dst.put_u8(0xE0);
        dst.put_u8(0);
        return;
    }
    let has_reason_str = d.reason_string.as_deref().is_some_and(|s| !s.is_empty());
    let has_props = d.session_expiry_interval.is_some()
        || has_reason_str
        || d.server_reference.is_some()
        || !d.user_properties.is_empty();
    if d.reason_code == 0x00 && !has_props {
        dst.put_u8(0xE0);
        dst.put_u8(0);
        return;
    }
    let mut body = BytesMut::with_capacity(16);
    body.put_u8(d.reason_code);
    let mut props = BytesMut::new();
    if let Some(exp) = d.session_expiry_interval {
        props.put_u8(prop_id::SESSION_EXPIRY_INTERVAL);
        props.put_u32(exp);
    }
    if let Some(ref sr) = d.server_reference {
        props.put_u8(prop_id::SERVER_REFERENCE);
        write_str(sr, &mut props);
    }
    if let Some(ref rs) = d.reason_string
        && !rs.is_empty()
    {
        props.put_u8(prop_id::REASON_STRING);
        write_str(rs, &mut props);
    }
    for (k, v) in &d.user_properties {
        props.put_u8(prop_id::USER_PROPERTY);
        write_str(k, &mut props);
        write_str(v, &mut props);
    }
    write_varint(props.len(), &mut body);
    body.extend_from_slice(&props);
    finish_frame(0xE0, &body, dst);
}

fn encode_auth(a: &AuthPacket, dst: &mut BytesMut) {
    let has_reason_str = a.reason_string.as_deref().is_some_and(|s| !s.is_empty());
    let has_props = a.auth_method.is_some()
        || a.auth_data.is_some()
        || has_reason_str
        || !a.user_properties.is_empty();
    if a.reason_code == 0x00 && !has_props {
        dst.put_u8(0xF0);
        dst.put_u8(0);
        return;
    }
    let mut body = BytesMut::with_capacity(32);
    body.put_u8(a.reason_code);
    let mut props = BytesMut::new();
    if let Some(ref m) = a.auth_method {
        props.put_u8(prop_id::AUTHENTICATION_METHOD);
        write_str(m, &mut props);
    }
    if let Some(ref d) = a.auth_data {
        props.put_u8(prop_id::AUTHENTICATION_DATA);
        write_bytes(d, &mut props);
    }
    if let Some(ref rs) = a.reason_string
        && !rs.is_empty()
    {
        props.put_u8(prop_id::REASON_STRING);
        write_str(rs, &mut props);
    }
    for (k, v) in &a.user_properties {
        props.put_u8(prop_id::USER_PROPERTY);
        write_str(k, &mut props);
        write_str(v, &mut props);
    }
    write_varint(props.len(), &mut body);
    body.extend_from_slice(&props);
    finish_frame(0xF0, &body, dst);
}

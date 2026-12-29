// -----------------------------------------------------------------------------
// Row keys, prefixes, and key parsers in NS_SESSION = 4
// -----------------------------------------------------------------------------

use broker_core::errors::BrokerError;
use broker_kv::{Key, PartitionKey, TableId};
use bytes::{BufMut, Bytes, BytesMut};
use common::types::StreamId;
use uuid::Uuid;

use crate::store::MAX_TOPIC_BYTES;

use super::{
    KIND_CURSOR, KIND_FILTER_FLOOR, KIND_INFLIGHT, KIND_INFLIGHT_CHUNK, KIND_QOS2_IN, KIND_SUB,
    NS_SESSION, ROW_ROOT, TAG_GEN, TAG_PURGE, TAG_WILL, check_size, corrupt,
};

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

/// Deterministic 2-byte lowercase hex shard prefix (`00`..`ff`) derived from `client_id`
/// so common-prefix fleets (`device-*`, `b3-q2-w*`) distribute uniformly across `NS_SESSION`
/// KV ranges instead of hot-spotting a single PartitionServer WAL.
#[inline]
fn session_hash_prefix(client_id: &str) -> [u8; 2] {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in client_id.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let folded =
        ((h >> 56) ^ (h >> 48) ^ (h >> 40) ^ (h >> 32) ^ (h >> 24) ^ (h >> 16) ^ (h >> 8) ^ h)
            as u8;
    [
        HEX_LOWER[(folded >> 4) as usize],
        HEX_LOWER[(folded & 0x0f) as usize],
    ]
}

fn session_partition_key_bytes(client_id: &str) -> Bytes {
    let prefix = session_hash_prefix(client_id);
    let mut buf = BytesMut::with_capacity(2 + client_id.len());
    buf.put_slice(&prefix);
    buf.put_slice(client_id.as_bytes());
    buf.freeze()
}

/// Extract the original MQTT `client_id` from a hash-prefixed `NS_SESSION` partition key.
pub fn parse_session_partition_client_id(raw: &[u8]) -> Option<&str> {
    if raw.len() < 3 {
        return None;
    }
    let cid = std::str::from_utf8(&raw[2..]).ok()?;
    (session_hash_prefix(cid) == raw[..2]).then_some(cid)
}

pub fn session_partition(client_id: &str) -> PartitionKey {
    PartitionKey::new(NS_SESSION, session_partition_key_bytes(client_id))
}

pub fn root_key(table: TableId, client_id: &str) -> Key {
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        Bytes::from_static(ROW_ROOT),
    )
}

pub fn will_decision_key(table: TableId, client_id: &str, will_id: Uuid) -> Key {
    let mut row = BytesMut::with_capacity(17);
    row.put_u8(TAG_WILL);
    row.put_slice(will_id.as_bytes());
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

pub fn purge_marker_key(table: TableId, client_id: &str, generation: Uuid) -> Key {
    let mut row = BytesMut::with_capacity(17);
    row.put_u8(TAG_PURGE);
    row.put_slice(generation.as_bytes());
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

pub fn subscription_key(
    table: TableId,
    client_id: &str,
    generation: Uuid,
    topic_filter: &str,
) -> Key {
    let mut row = BytesMut::with_capacity(18 + topic_filter.len());
    row.put_u8(TAG_GEN);
    row.put_slice(generation.as_bytes());
    row.put_u8(KIND_SUB);
    row.put_slice(topic_filter.as_bytes());
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

pub fn cursor_key(table: TableId, client_id: &str, generation: Uuid, stream_id: StreamId) -> Key {
    let mut row = BytesMut::with_capacity(22);
    row.put_u8(TAG_GEN);
    row.put_slice(generation.as_bytes());
    row.put_u8(KIND_CURSOR);
    row.put_u32(stream_id.0);
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

pub fn filter_floor_key(
    table: TableId,
    client_id: &str,
    generation: Uuid,
    topic_filter: &str,
    stream_id: StreamId,
) -> Result<Key, BrokerError> {
    check_size(topic_filter.len(), MAX_TOPIC_BYTES)?;
    let filter_len = u16::try_from(topic_filter.len())
        .map_err(|_| corrupt("topic filter exceeds u16 length"))?;
    let mut row = BytesMut::with_capacity(24 + topic_filter.len());
    row.put_u8(TAG_GEN);
    row.put_slice(generation.as_bytes());
    row.put_u8(KIND_FILTER_FLOOR);
    row.put_u16(filter_len);
    row.put_slice(topic_filter.as_bytes());
    row.put_u32(stream_id.0);
    Ok(Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    ))
}

pub fn inflight_out_key(table: TableId, client_id: &str, generation: Uuid, packet_id: u16) -> Key {
    let mut row = BytesMut::with_capacity(20);
    row.put_u8(TAG_GEN);
    row.put_slice(generation.as_bytes());
    row.put_u8(KIND_INFLIGHT);
    row.put_u16(packet_id);
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

pub fn inflight_chunk_key(
    table: TableId,
    client_id: &str,
    generation: Uuid,
    packet_id: u16,
    chunk_idx: u32,
) -> Key {
    let mut row = BytesMut::with_capacity(24);
    row.put_u8(TAG_GEN);
    row.put_slice(generation.as_bytes());
    row.put_u8(KIND_INFLIGHT_CHUNK);
    row.put_u16(packet_id);
    row.put_u32(chunk_idx);
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

pub fn qos2_in_key(table: TableId, client_id: &str, generation: Uuid, packet_id: u16) -> Key {
    let mut row = BytesMut::with_capacity(20);
    row.put_u8(TAG_GEN);
    row.put_slice(generation.as_bytes());
    row.put_u8(KIND_QOS2_IN);
    row.put_u16(packet_id);
    Key::new(
        table,
        NS_SESSION,
        session_partition_key_bytes(client_id),
        row.freeze(),
    )
}

fn prefix_successor(prefix: &[u8]) -> Bytes {
    let i = prefix
        .iter()
        .rposition(|&b| b != u8::MAX)
        .expect("session key prefix starts with ASCII tag < 0xFF");
    let mut end = BytesMut::from(&prefix[..=i]);
    end[i] += 1;
    end.freeze()
}

pub fn gen_row_range(generation: Uuid) -> (Bytes, Bytes) {
    let mut start = BytesMut::with_capacity(17);
    start.put_u8(TAG_GEN);
    start.put_slice(generation.as_bytes());
    let start = start.freeze();
    let end = prefix_successor(&start);
    (start, end)
}

pub(super) fn gen_kind_row_range(generation: Uuid, kind: u8) -> (Bytes, Bytes) {
    let mut start = BytesMut::with_capacity(18);
    start.put_u8(TAG_GEN);
    start.put_slice(generation.as_bytes());
    start.put_u8(kind);
    let start = start.freeze();
    let end = prefix_successor(&start);
    (start, end)
}

pub(super) fn inflight_chunk_row_range(generation: Uuid, packet_id: u16) -> (Bytes, Bytes) {
    let mut start = BytesMut::with_capacity(20);
    start.put_u8(TAG_GEN);
    start.put_slice(generation.as_bytes());
    start.put_u8(KIND_INFLIGHT_CHUNK);
    start.put_u16(packet_id);
    let start = start.freeze();
    let end = prefix_successor(&start);
    (start, end)
}

/// Parsed classification of a row key in `NS_SESSION = 4` (used by `audit_sessions`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionRowKey {
    Root,
    WillDecision(Uuid),
    PurgeMarker(Uuid),
    Child { generation: Uuid, kind: u8 },
}

pub fn parse_session_row_key(row: &[u8]) -> Option<SessionRowKey> {
    if row == ROW_ROOT {
        return Some(SessionRowKey::Root);
    }
    if row.len() == 17 && row[0] == TAG_WILL {
        let id = Uuid::from_slice(&row[1..17]).ok()?;
        return (!id.is_nil()).then_some(SessionRowKey::WillDecision(id));
    }
    if row.len() == 17 && row[0] == TAG_PURGE {
        let gen_id = Uuid::from_slice(&row[1..17]).ok()?;
        return (!gen_id.is_nil()).then_some(SessionRowKey::PurgeMarker(gen_id));
    }
    if row.len() >= 18 && row[0] == TAG_GEN {
        let gen_id = Uuid::from_slice(&row[1..17]).ok()?;
        return (!gen_id.is_nil()).then_some(SessionRowKey::Child {
            generation: gen_id,
            kind: row[17],
        });
    }
    None
}

pub(super) fn parse_subscription_filter(
    row: &[u8],
    expected_gen: Uuid,
) -> Result<String, BrokerError> {
    if row.len() < 18 || row[0] != TAG_GEN || row[17] != KIND_SUB {
        return Err(corrupt("invalid subscription row key"));
    }
    if &row[1..17] != expected_gen.as_bytes() {
        return Err(corrupt("subscription row key generation mismatch"));
    }
    std::str::from_utf8(&row[18..])
        .map(str::to_owned)
        .map_err(|_| corrupt("non-UTF-8 subscription filter in KV"))
}

pub(super) fn parse_cursor_stream_id(
    row: &[u8],
    expected_gen: Uuid,
) -> Result<StreamId, BrokerError> {
    if row.len() != 22 || row[0] != TAG_GEN || row[17] != KIND_CURSOR {
        return Err(corrupt("invalid cursor row key"));
    }
    if &row[1..17] != expected_gen.as_bytes() {
        return Err(corrupt("cursor row key generation mismatch"));
    }
    Ok(StreamId(u32::from_be_bytes(
        row[18..22].try_into().unwrap(),
    )))
}

pub(super) fn parse_inflight_packet_id(row: &[u8], expected_gen: Uuid) -> Result<u16, BrokerError> {
    if row.len() != 20 || row[0] != TAG_GEN || row[17] != KIND_INFLIGHT {
        return Err(corrupt("invalid inflight row key"));
    }
    if &row[1..17] != expected_gen.as_bytes() {
        return Err(corrupt("inflight row key generation mismatch"));
    }
    Ok(u16::from_be_bytes([row[18], row[19]]))
}

pub(super) fn parse_qos2_in_packet_id(row: &[u8], expected_gen: Uuid) -> Result<u16, BrokerError> {
    if row.len() != 20 || row[0] != TAG_GEN || row[17] != KIND_QOS2_IN {
        return Err(corrupt("invalid qos2_in row key"));
    }
    if &row[1..17] != expected_gen.as_bytes() {
        return Err(corrupt("qos2_in row key generation mismatch"));
    }
    Ok(u16::from_be_bytes([row[18], row[19]]))
}

pub(super) fn parse_inflight_chunk_idx(
    row: &[u8],
    expected_gen: Uuid,
    expected_packet_id: u16,
) -> Result<u32, BrokerError> {
    if row.len() != 24 || row[0] != TAG_GEN || row[17] != KIND_INFLIGHT_CHUNK {
        return Err(corrupt("invalid inflight chunk row key"));
    }
    if &row[1..17] != expected_gen.as_bytes()
        || u16::from_be_bytes([row[18], row[19]]) != expected_packet_id
    {
        return Err(corrupt("inflight chunk row key mismatch"));
    }
    Ok(u32::from_be_bytes(row[20..24].try_into().unwrap()))
}

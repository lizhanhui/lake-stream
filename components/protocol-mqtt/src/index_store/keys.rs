//! Key builders and shard-prefix helpers for `NS_SHARE_CURSOR = 5` and `NS_INDEX = 6`.

use broker_core::errors::BrokerError;
use bytes::{BufMut, Bytes, BytesMut};
use common::types::StreamId;
use partition_client::{Key, TableId};
use uuid::Uuid;

use crate::client_hash::{
    SHARD_PREFIX_LEN, client_index_shard_prefix, index_shard, index_shard_prefix,
};
use crate::store::{MAX_SHARE_GROUP_BYTES, MAX_TOPIC_BYTES};
use crate::will::WorkState;

use super::codecs::encode_i32_ordered;
use super::{
    NS_INDEX, NS_SHARE_CURSOR, TAG_CLIENT_PTR, TAG_EXPIRY, TAG_OWNER, TAG_PURGE_PRIMARY,
    TAG_PURGE_WAKE, TAG_WILL_PRIMARY, TAG_WILL_WAKE, check_size,
};

pub fn share_cursor_key(
    table: TableId,
    share_group: &str,
    topic_filter: &str,
    stream_id: StreamId,
) -> Result<Key, BrokerError> {
    check_size(share_group.len(), MAX_SHARE_GROUP_BYTES)?;
    check_size(topic_filter.len(), MAX_TOPIC_BYTES)?;
    let mut pk = BytesMut::with_capacity(2 + share_group.len() + topic_filter.len());
    pk.put_u16(share_group.len() as u16);
    pk.put_slice(share_group.as_bytes());
    pk.put_slice(topic_filter.as_bytes());
    let mut row = BytesMut::with_capacity(5);
    row.put_u8(b'c');
    row.put_u32(stream_id.0);
    Ok(Key::new(table, NS_SHARE_CURSOR, pk.freeze(), row.freeze()))
}

#[inline]
pub(super) fn shard_tag_start(shard: u8, tag: u8) -> Bytes {
    let prefix = index_shard_prefix(shard);
    Bytes::copy_from_slice(&[prefix[0], prefix[1], tag])
}

#[inline]
pub(super) fn shard_tag_end(shard: u8, tag: u8) -> Bytes {
    let prefix = index_shard_prefix(shard);
    Bytes::copy_from_slice(&[prefix[0], prefix[1], tag + 1])
}

pub(super) fn client_ptr_key(table: TableId, client_id: &str) -> Key {
    let prefix = client_index_shard_prefix(client_id);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 1 + client_id.len());
    pk.put_slice(&prefix);
    pk.put_u8(TAG_CLIENT_PTR);
    pk.put_slice(client_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"p"))
}

pub(super) const OWNER_KIND_SESSION: u8 = b's';
pub(super) const OWNER_KIND_STAGING_WILL: u8 = b'w';

pub(super) fn owner_session_key(
    table: TableId,
    broker_id: i32,
    incarnation_id: u64,
    client_id: &str,
) -> Key {
    let prefix = client_index_shard_prefix(client_id);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 14 + client_id.len());
    pk.put_slice(&prefix);
    pk.put_u8(TAG_OWNER);
    pk.put_u32(encode_i32_ordered(broker_id));
    pk.put_u64(incarnation_id);
    pk.put_u8(OWNER_KIND_SESSION);
    pk.put_slice(client_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"s"))
}

pub(super) fn owner_staging_will_key(
    table: TableId,
    broker_id: i32,
    incarnation_id: u64,
    client_id: &str,
    will_id: Uuid,
) -> Key {
    let prefix = client_index_shard_prefix(client_id);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 14 + client_id.len());
    pk.put_slice(&prefix);
    pk.put_u8(TAG_OWNER);
    pk.put_u32(encode_i32_ordered(broker_id));
    pk.put_u64(incarnation_id);
    pk.put_u8(OWNER_KIND_STAGING_WILL);
    pk.put_slice(client_id.as_bytes());
    let mut row = BytesMut::with_capacity(17);
    row.put_u8(b'w');
    row.put_slice(will_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), row.freeze())
}

pub(super) fn owner_kind_end(shard: u8, broker_id: i32, incarnation_id: u64, kind: u8) -> Bytes {
    let prefix = index_shard_prefix(shard);
    let mut buf = BytesMut::with_capacity(SHARD_PREFIX_LEN + 14);
    buf.put_slice(&prefix);
    buf.put_u8(TAG_OWNER);
    buf.put_u32(encode_i32_ordered(broker_id));
    buf.put_u64(incarnation_id);
    buf.put_u8(kind + 1);
    buf.freeze()
}

pub(super) fn expiry_key(table: TableId, expires_at_ms: u64, client_id: &str) -> Key {
    let prefix = client_index_shard_prefix(client_id);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 9 + client_id.len());
    pk.put_slice(&prefix);
    pk.put_u8(TAG_EXPIRY);
    pk.put_u64(expires_at_ms);
    pk.put_slice(client_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"e"))
}

pub(super) fn will_primary_key_for_shard(table: TableId, shard: u8, will_id: Uuid) -> Key {
    let prefix = index_shard_prefix(shard);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 17);
    pk.put_slice(&prefix);
    pk.put_u8(TAG_WILL_PRIMARY);
    pk.put_slice(will_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"w"))
}

pub(super) fn will_primary_key(table: TableId, client_id: &str, will_id: Uuid) -> Key {
    will_primary_key_for_shard(table, index_shard(client_id), will_id)
}

pub(super) fn will_wake_key(
    table: TableId,
    client_id: &str,
    state: WorkState,
    next_wake_ms: u64,
    will_id: Uuid,
) -> Key {
    let prefix = client_index_shard_prefix(client_id);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 26);
    pk.put_slice(&prefix);
    pk.put_u8(TAG_WILL_WAKE);
    pk.put_u8(state as u8);
    pk.put_u64(next_wake_ms);
    pk.put_slice(will_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"i"))
}

pub(super) fn purge_primary_key_for_shard(
    table: TableId,
    shard: u8,
    client_id: &str,
    generation: Uuid,
) -> Key {
    let prefix = index_shard_prefix(shard);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 19 + client_id.len());
    pk.put_slice(&prefix);
    pk.put_u8(TAG_PURGE_PRIMARY);
    pk.put_u16(client_id.len() as u16);
    pk.put_slice(client_id.as_bytes());
    pk.put_slice(generation.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"g"))
}

pub(super) fn purge_primary_key(table: TableId, client_id: &str, generation: Uuid) -> Key {
    purge_primary_key_for_shard(table, index_shard(client_id), client_id, generation)
}

pub(super) fn purge_wake_key(
    table: TableId,
    next_wake_ms: u64,
    client_id: &str,
    generation: Uuid,
) -> Key {
    let prefix = client_index_shard_prefix(client_id);
    let mut pk = BytesMut::with_capacity(SHARD_PREFIX_LEN + 27 + client_id.len());
    pk.put_slice(&prefix);
    pk.put_u8(TAG_PURGE_WAKE);
    pk.put_u64(next_wake_ms);
    pk.put_u16(client_id.len() as u16);
    pk.put_slice(client_id.as_bytes());
    pk.put_slice(generation.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"p"))
}

pub(super) fn next_owner_prefix(shard: u8, broker_id: i32, incarnation_id: u64) -> Bytes {
    let prefix = index_shard_prefix(shard);
    let b_ord = encode_i32_ordered(broker_id);
    if let Some(next_inc) = incarnation_id.checked_add(1) {
        let mut buf = BytesMut::with_capacity(SHARD_PREFIX_LEN + 13);
        buf.put_slice(&prefix);
        buf.put_u8(TAG_OWNER);
        buf.put_u32(b_ord);
        buf.put_u64(next_inc);
        buf.freeze()
    } else if let Some(next_b) = b_ord.checked_add(1) {
        let mut buf = BytesMut::with_capacity(SHARD_PREFIX_LEN + 13);
        buf.put_slice(&prefix);
        buf.put_u8(TAG_OWNER);
        buf.put_u32(next_b);
        buf.put_u64(0);
        buf.freeze()
    } else {
        shard_tag_end(shard, TAG_OWNER)
    }
}

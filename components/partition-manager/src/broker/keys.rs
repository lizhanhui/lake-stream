//! Order-preserving RocksDB key schema under prefix `B/` for PM broker metadata.
//!
//! Strictly disjoint from OpenRaft log keys (`L...`) and placement keys (`state`, `snapshot`,
//! `vote`, `committed`, `purged`, `pm_identity`).

use bytes::BytesMut;
use partition_api::broker::StagingKind;
use partition_api::broker::algo::{decode_i32_ordered, encode_i32_ordered, push_escaped_bytes};
use uuid::Uuid;

pub const BROKER_PREFIX: &[u8] = b"B/";
pub const KEY_POLICY: &[u8] = b"B/meta/policy";
pub const KEY_COUNTERS: &[u8] = b"B/meta/counters";

pub const PREFIX_RECEIPT: &[u8] = b"B/rcpt/";
pub const PREFIX_RECEIPT_EXPIRY: &[u8] = b"B/rcpt_exp/";
pub const PREFIX_NODE: &[u8] = b"B/node/";
pub const PREFIX_BOOT: &[u8] = b"B/node_boot/";
pub const PREFIX_KAFKA_JOIN: &[u8] = b"B/node_kafka_join/";
pub const PREFIX_DEATH: &[u8] = b"B/death/";
pub const PREFIX_DEATH_TIME: &[u8] = b"B/death_time/";
pub const PREFIX_STAGE_META: &[u8] = b"B/stage_meta/";
pub const PREFIX_STAGE_PART: &[u8] = b"B/stage_part/";
pub const PREFIX_STAGE_EXPIRY: &[u8] = b"B/stage_exp/";
pub const PREFIX_TOPIC: &[u8] = b"B/topic/";
pub const PREFIX_TOPIC_NAME: &[u8] = b"B/topic_name/";
pub const PREFIX_TOPIC_PART: &[u8] = b"B/topic_part/";
pub const PREFIX_TOPIC_STREAM: &[u8] = b"B/topic_stream/";
pub const PREFIX_TOPIC_REMOVED: &[u8] = b"B/topic_rem/";
pub const PREFIX_BINDING: &[u8] = b"B/bind/";
pub const PREFIX_ATG_NODE: &[u8] = b"B/atg_node/";
pub const PREFIX_ATG_BRANCH: &[u8] = b"B/atg_branch/";
pub const PREFIX_ATG_EPOCH: &[u8] = b"B/atg_epoch/";
pub const PREFIX_ATG_STREAM: &[u8] = b"B/atg_stream/";
pub const PREFIX_ATG_STREAM_ID: &[u8] = b"B/atg_stream_id/";
pub const PREFIX_GROUP: &[u8] = b"B/grp/";
pub const PREFIX_GROUP_MEMBER: &[u8] = b"B/grp_mem/";
pub const PREFIX_OFFSET: &[u8] = b"B/off/";
pub const PREFIX_OFFSET_TOPIC: &[u8] = b"B/off_topic/";
pub const PREFIX_ROUTE_HEAD: &[u8] = b"B/rhead/";
pub const PREFIX_SUB_ROUTE: &[u8] = b"B/sub/";
pub const PREFIX_SHARED_SUB_ROUTE: &[u8] = b"B/ssub/";

pub fn receipt_key(request_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_RECEIPT.len() + 16);
    k.extend_from_slice(PREFIX_RECEIPT);
    k.extend_from_slice(request_id.as_bytes());
    k
}

pub fn receipt_expiry_key(valid_until_ms: u64, request_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_RECEIPT_EXPIRY.len() + 24);
    k.extend_from_slice(PREFIX_RECEIPT_EXPIRY);
    k.extend_from_slice(&valid_until_ms.to_be_bytes());
    k.extend_from_slice(request_id.as_bytes());
    k
}

pub fn parse_receipt_expiry_key(key: &[u8]) -> Option<(u64, Uuid)> {
    let rest = key.strip_prefix(PREFIX_RECEIPT_EXPIRY)?;
    if rest.len() != 24 {
        return None;
    }
    let valid_until_ms = u64::from_be_bytes(rest[0..8].try_into().ok()?);
    let request_id = Uuid::from_slice(&rest[8..24]).ok()?;
    Some((valid_until_ms, request_id))
}

pub fn node_key(broker_id: i32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_NODE.len() + 4);
    k.extend_from_slice(PREFIX_NODE);
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k
}

pub fn parse_node_key(key: &[u8]) -> Option<i32> {
    let rest = key.strip_prefix(PREFIX_NODE)?;
    if rest.len() != 4 {
        return None;
    }
    Some(decode_i32_ordered(rest.try_into().ok()?))
}

pub fn boot_key(boot_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_BOOT.len() + 16);
    k.extend_from_slice(PREFIX_BOOT);
    k.extend_from_slice(boot_id.as_bytes());
    k
}

pub fn kafka_join_key(kafka_epoch: u64, broker_id: i32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_KAFKA_JOIN.len() + 12);
    k.extend_from_slice(PREFIX_KAFKA_JOIN);
    k.extend_from_slice(&kafka_epoch.to_be_bytes());
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k
}

pub fn death_key(broker_id: i32, incarnation_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_DEATH.len() + 12);
    k.extend_from_slice(PREFIX_DEATH);
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k.extend_from_slice(&incarnation_id.to_be_bytes());
    k
}

pub fn death_time_key(died_at_ms: u64, broker_id: i32, incarnation_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_DEATH_TIME.len() + 20);
    k.extend_from_slice(PREFIX_DEATH_TIME);
    k.extend_from_slice(&died_at_ms.to_be_bytes());
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k.extend_from_slice(&incarnation_id.to_be_bytes());
    k
}

pub fn parse_death_time_key(key: &[u8]) -> Option<(u64, i32, u64)> {
    let rest = key.strip_prefix(PREFIX_DEATH_TIME)?;
    if rest.len() != 20 {
        return None;
    }
    let died_at_ms = u64::from_be_bytes(rest[0..8].try_into().ok()?);
    let broker_id = decode_i32_ordered(rest[8..12].try_into().ok()?);
    let incarnation_id = u64::from_be_bytes(rest[12..20].try_into().ok()?);
    Some((died_at_ms, broker_id, incarnation_id))
}

pub fn stage_meta_key(kind: StagingKind, owner_key: &[u8], staged_version: u64) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(PREFIX_STAGE_META.len() + owner_key.len() + 12);
    buf.extend_from_slice(PREFIX_STAGE_META);
    buf.extend_from_slice(&[kind as u8]);
    push_escaped_bytes(&mut buf, owner_key);
    buf.extend_from_slice(&staged_version.to_be_bytes());
    buf.to_vec()
}

pub fn stage_part_key(
    kind: StagingKind,
    owner_key: &[u8],
    staged_version: u64,
    ordinal: u32,
) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(PREFIX_STAGE_PART.len() + owner_key.len() + 16);
    buf.extend_from_slice(PREFIX_STAGE_PART);
    buf.extend_from_slice(&[kind as u8]);
    push_escaped_bytes(&mut buf, owner_key);
    buf.extend_from_slice(&staged_version.to_be_bytes());
    buf.extend_from_slice(&ordinal.to_be_bytes());
    buf.to_vec()
}

pub fn stage_expiry_key(expires_at_ms: u64, staged_version: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_STAGE_EXPIRY.len() + 16);
    k.extend_from_slice(PREFIX_STAGE_EXPIRY);
    k.extend_from_slice(&expires_at_ms.to_be_bytes());
    k.extend_from_slice(&staged_version.to_be_bytes());
    k
}

pub fn topic_key(topic_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC.len() + 16);
    k.extend_from_slice(PREFIX_TOPIC);
    k.extend_from_slice(topic_id.as_bytes());
    k
}

pub fn topic_name_key(name: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC_NAME.len() + name.len());
    k.extend_from_slice(PREFIX_TOPIC_NAME);
    k.extend_from_slice(name.as_bytes());
    k
}

pub fn topic_part_prefix(topic_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC_PART.len() + 16);
    k.extend_from_slice(PREFIX_TOPIC_PART);
    k.extend_from_slice(topic_id.as_bytes());
    k
}

pub fn topic_part_key(topic_id: Uuid, partition_idx: i32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC_PART.len() + 20);
    k.extend_from_slice(PREFIX_TOPIC_PART);
    k.extend_from_slice(topic_id.as_bytes());
    k.extend_from_slice(&encode_i32_ordered(partition_idx));
    k
}

pub fn topic_stream_key(stream_id: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC_STREAM.len() + 4);
    k.extend_from_slice(PREFIX_TOPIC_STREAM);
    k.extend_from_slice(&stream_id.to_be_bytes());
    k
}

pub fn topic_removed_prefix(topic_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC_REMOVED.len() + 16);
    k.extend_from_slice(PREFIX_TOPIC_REMOVED);
    k.extend_from_slice(topic_id.as_bytes());
    k
}

pub fn topic_removed_key(topic_id: Uuid, partition_idx: i32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_TOPIC_REMOVED.len() + 20);
    k.extend_from_slice(PREFIX_TOPIC_REMOVED);
    k.extend_from_slice(topic_id.as_bytes());
    k.extend_from_slice(&encode_i32_ordered(partition_idx));
    k
}

pub fn binding_gen_prefix(dest_type: u8, dest_id: Uuid, bindings_gen: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_BINDING.len() + 25);
    k.extend_from_slice(PREFIX_BINDING);
    k.push(dest_type);
    k.extend_from_slice(dest_id.as_bytes());
    k.extend_from_slice(&bindings_gen.to_be_bytes());
    k
}

pub fn binding_dest_prefix(dest_type: u8, dest_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_BINDING.len() + 17);
    k.extend_from_slice(PREFIX_BINDING);
    k.push(dest_type);
    k.extend_from_slice(dest_id.as_bytes());
    k
}

pub fn binding_key(dest_type: u8, dest_id: Uuid, bindings_gen: u64, filter: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_BINDING.len() + 25 + filter.len());
    k.extend_from_slice(PREFIX_BINDING);
    k.push(dest_type);
    k.extend_from_slice(dest_id.as_bytes());
    k.extend_from_slice(&bindings_gen.to_be_bytes());
    k.extend_from_slice(filter.as_bytes());
    k
}

pub fn atg_node_key(node_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_ATG_NODE.len() + 8);
    k.extend_from_slice(PREFIX_ATG_NODE);
    k.extend_from_slice(&node_id.to_be_bytes());
    k
}

pub fn atg_branch_key(parent_node_id: u64, kind: u8, segment: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_ATG_BRANCH.len() + 9 + segment.len());
    k.extend_from_slice(PREFIX_ATG_BRANCH);
    k.extend_from_slice(&parent_node_id.to_be_bytes());
    k.push(kind);
    k.extend_from_slice(segment.as_bytes());
    k
}

pub fn atg_epoch_key(epoch: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_ATG_EPOCH.len() + 8);
    k.extend_from_slice(PREFIX_ATG_EPOCH);
    k.extend_from_slice(&epoch.to_be_bytes());
    k
}

pub fn parse_atg_epoch_key(key: &[u8]) -> Option<u64> {
    let rest = key.strip_prefix(PREFIX_ATG_EPOCH)?;
    if rest.len() != 8 {
        return None;
    }
    Some(u64::from_be_bytes(rest.try_into().ok()?))
}

pub fn atg_stream_key(route_hash: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_ATG_STREAM.len() + 8);
    k.extend_from_slice(PREFIX_ATG_STREAM);
    k.extend_from_slice(&route_hash.to_be_bytes());
    k
}

pub fn atg_stream_id_key(stream_id: u32) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_ATG_STREAM_ID.len() + 4);
    k.extend_from_slice(PREFIX_ATG_STREAM_ID);
    k.extend_from_slice(&stream_id.to_be_bytes());
    k
}

pub fn group_key(group_id: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_GROUP.len() + group_id.len());
    k.extend_from_slice(PREFIX_GROUP);
    k.extend_from_slice(group_id.as_bytes());
    k
}

pub fn group_member_version_prefix(group_id: &str, group_version: u64) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(PREFIX_GROUP_MEMBER.len() + group_id.len() + 10);
    buf.extend_from_slice(PREFIX_GROUP_MEMBER);
    push_escaped_bytes(&mut buf, group_id.as_bytes());
    buf.extend_from_slice(&group_version.to_be_bytes());
    buf.to_vec()
}

pub fn group_member_key(group_id: &str, group_version: u64, member_id: &str) -> Vec<u8> {
    let mut buf =
        BytesMut::with_capacity(PREFIX_GROUP_MEMBER.len() + group_id.len() + member_id.len() + 10);
    buf.extend_from_slice(PREFIX_GROUP_MEMBER);
    push_escaped_bytes(&mut buf, group_id.as_bytes());
    buf.extend_from_slice(&group_version.to_be_bytes());
    buf.extend_from_slice(member_id.as_bytes());
    buf.to_vec()
}

pub fn offset_group_prefix(group_id: &str) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(PREFIX_OFFSET.len() + group_id.len() + 2);
    buf.extend_from_slice(PREFIX_OFFSET);
    push_escaped_bytes(&mut buf, group_id.as_bytes());
    buf.to_vec()
}

pub fn offset_key(group_id: &str, topic_id: Uuid, partition_idx: i32) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(PREFIX_OFFSET.len() + group_id.len() + 22);
    buf.extend_from_slice(PREFIX_OFFSET);
    push_escaped_bytes(&mut buf, group_id.as_bytes());
    buf.extend_from_slice(topic_id.as_bytes());
    buf.extend_from_slice(&encode_i32_ordered(partition_idx));
    buf.to_vec()
}

pub fn offset_topic_prefix(topic_id: Uuid) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_OFFSET_TOPIC.len() + 16);
    k.extend_from_slice(PREFIX_OFFSET_TOPIC);
    k.extend_from_slice(topic_id.as_bytes());
    k
}

pub fn offset_topic_key(topic_id: Uuid, group_id: &str, partition_idx: i32) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(PREFIX_OFFSET_TOPIC.len() + 22 + group_id.len());
    buf.extend_from_slice(PREFIX_OFFSET_TOPIC);
    buf.extend_from_slice(topic_id.as_bytes());
    push_escaped_bytes(&mut buf, group_id.as_bytes());
    buf.extend_from_slice(&encode_i32_ordered(partition_idx));
    buf.to_vec()
}

pub fn parse_offset_topic_key(key: &[u8]) -> Option<(Uuid, String, i32)> {
    let rest = key.strip_prefix(PREFIX_OFFSET_TOPIC)?;
    if rest.len() < 16 {
        return None;
    }
    let topic_id = Uuid::from_slice(&rest[..16]).ok()?;
    let (group_bytes, tail) = partition_api::broker::algo::take_escaped_bytes(&rest[16..])?;
    if tail.len() != 4 {
        return None;
    }
    let group_id = String::from_utf8(group_bytes.to_vec()).ok()?;
    let partition_idx = decode_i32_ordered(tail.try_into().ok()?);
    Some((topic_id, group_id, partition_idx))
}

pub fn route_head_key(broker_id: i32, incarnation_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_ROUTE_HEAD.len() + 12);
    k.extend_from_slice(PREFIX_ROUTE_HEAD);
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k.extend_from_slice(&incarnation_id.to_be_bytes());
    k
}

pub fn sub_route_peer_prefix(broker_id: i32, incarnation_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_SUB_ROUTE.len() + 12);
    k.extend_from_slice(PREFIX_SUB_ROUTE);
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k.extend_from_slice(&incarnation_id.to_be_bytes());
    k
}

pub fn sub_route_key(broker_id: i32, incarnation_id: u64, filter: &str) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_SUB_ROUTE.len() + 12 + filter.len());
    k.extend_from_slice(PREFIX_SUB_ROUTE);
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k.extend_from_slice(&incarnation_id.to_be_bytes());
    k.extend_from_slice(filter.as_bytes());
    k
}

pub fn shared_sub_route_peer_prefix(broker_id: i32, incarnation_id: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(PREFIX_SHARED_SUB_ROUTE.len() + 12);
    k.extend_from_slice(PREFIX_SHARED_SUB_ROUTE);
    k.extend_from_slice(&encode_i32_ordered(broker_id));
    k.extend_from_slice(&incarnation_id.to_be_bytes());
    k
}

pub fn shared_sub_route_key(
    broker_id: i32,
    incarnation_id: u64,
    share_group: &str,
    filter: &str,
) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(
        PREFIX_SHARED_SUB_ROUTE.len() + 14 + share_group.len() + filter.len(),
    );
    buf.extend_from_slice(PREFIX_SHARED_SUB_ROUTE);
    buf.extend_from_slice(&encode_i32_ordered(broker_id));
    buf.extend_from_slice(&incarnation_id.to_be_bytes());
    push_escaped_bytes(&mut buf, share_group.as_bytes());
    buf.extend_from_slice(filter.as_bytes());
    buf.to_vec()
}

pub fn parse_shared_sub_route_suffix(suffix: &[u8]) -> Option<(String, String)> {
    let (group_bytes, filter_bytes) = partition_api::broker::algo::take_escaped_bytes(suffix)?;
    let group = String::from_utf8(group_bytes.to_vec()).ok()?;
    let filter = String::from_utf8(filter_bytes.to_vec()).ok()?;
    Some((group, filter))
}

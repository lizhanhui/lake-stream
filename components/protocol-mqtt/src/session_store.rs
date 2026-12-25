//! Partition KV session state store (`NS_SESSION = 4`) for MQTT v3.1.1 / v5.0 (M6a).
//!
//! Every per-`ClientID` record—session root (`b"s"`), Will lifecycle decisions
//! (`b"w" || will_id`), generation purge tombstones (`b"x" || gen`), and generation-scoped
//! child rows (`b"g" || gen || {S,C,F,I,K,Q}`)—shares one `(TableId, NS_SESSION, client_id)`
//! atomic group in `broker-kv`.
//!
//! No KV TTL is set on any `NS_SESSION` row: lifecycle transitions, session expiry, Will
//! decisions, and generation cleanup are strictly driven by explicit revision-fenced CAS.

use std::collections::HashMap;
use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use broker_core::record_batch::MqttRecordMetadata;
use broker_kv::{
    Condition, Error as KvError, Key, Mutation, MutationAction, PageLimit, PartitionClient,
    PartitionKey, Query, Record, Scan, TableId, ordered,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use common::types::StreamId;
use uuid::Uuid;

use crate::retained::{MAX_WAL_FRAME_BYTES, RetainedIntent};
use crate::store::{
    DurableSub, InflightIn, InflightOut, InflightStep, MAX_CLIENT_ID_BYTES, MAX_TOPIC_BYTES,
    Qos2DeleteOutcome, Qos2ReserveOutcome, Qos2Stage,
};
use crate::will_store::covers_mqtt_objects;

/// Namespace for per-ClientID MQTT session state (`SessionRoot`, `WillDecision`, children, purge).
pub const NS_SESSION: u16 = 4;

const CODEC_VERSION: u8 = 1;

// Exact WAL framing overhead constants matching `components/partition-server/src/codec.rs`.
const WAL_FRAME_HEADER: usize = 52;
const WAL_ROW_OVERHEAD: usize = 26;
const WAL_VALUE_HEADER: usize = 17;
const WAL_REVISION_KEY_LEN: usize = 2;
const WAL_REVISION_VAL_LEN: usize = 8;
const WAL_RECEIPT_VAL_LEN: usize = 48;
const WAL_MAX_KEYS: usize = 1024;

/// Maximum ops per chunked child-state write batch (slot 0 is `Check(b"s")`).
pub const MAX_SESSION_BATCH_OPS: usize = 512;
/// Target WAL frame budget for multi-row child batches (hard limit is `MAX_WAL_FRAME_BYTES`).
pub const SESSION_BATCH_TARGET_WAL_BYTES: usize = 960 * 1024;
/// Maximum final cursors folded inline into `close_session` before pre-flushing.
pub const MAX_CLOSE_INLINE_CURSORS: usize = 64;
/// Maximum child keys deleted per generation-purge batch.
pub const MAX_PURGE_BATCH_DELETES: usize = 256;
/// Chunk payload size for oversized outbound QoS 1/2 `InflightOut` messages (`> ~980 KiB`).
pub const INFLIGHT_CHUNK_BYTES: usize = 512 * 1024;
/// Hard ceiling on chunk count per outbound `InflightOut` (`32 MiB`).
pub const MAX_INFLIGHT_CHUNKS: usize = 64;

const MAX_STALE_CURSOR_RESTARTS: usize = 64;
const MAX_CURSOR_CONFLICT_RETRIES: usize = 8;
const ROW_ROOT: &[u8] = b"s";
const TAG_GEN: u8 = b'g';
const TAG_WILL: u8 = b'w';
const TAG_PURGE: u8 = b'x';
const KIND_SUB: u8 = b'S';
const KIND_CURSOR: u8 = b'C';
const KIND_FILTER_FLOOR: u8 = b'F';
const KIND_INFLIGHT: u8 = b'I';
const KIND_INFLIGHT_CHUNK: u8 = b'K';
const KIND_QOS2_IN: u8 = b'Q';

fn corrupt(message: &'static str) -> BrokerError {
    InternalSnafu { message }.build()
}

fn check_size(actual_bytes: usize, max_bytes: usize) -> Result<(), BrokerError> {
    if actual_bytes > max_bytes {
        return MessageTooLargeSnafu {
            actual_bytes,
            max_bytes,
        }
        .fail();
    }
    Ok(())
}

/// Exact SlateDB WAL frame byte count for a `write_batch`, matching
/// `components/partition-server/src/codec.rs::prepare`.
pub fn estimate_batch_wal_bytes(ops: &[Mutation]) -> Result<usize, BrokerError> {
    if ops.is_empty() || ops.len() > WAL_MAX_KEYS {
        return InternalSnafu {
            message: "invalid session KV batch size",
        }
        .fail();
    }
    let receipt_len = ordered::receipt(&ops[0].key, Uuid::nil())
        .map_err(|_| corrupt("failed to encode session receipt key"))?
        .len();
    let mut budget = WAL_FRAME_HEADER
        + WAL_ROW_OVERHEAD * 2
        + WAL_REVISION_KEY_LEN
        + WAL_REVISION_VAL_LEN
        + receipt_len
        + WAL_RECEIPT_VAL_LEN;
    for op in ops {
        let key_len = ordered::encode(&op.key)
            .map_err(|_| corrupt("failed to encode session row key"))?
            .len();
        match &op.action {
            MutationAction::Put(val) => {
                budget = budget
                    .saturating_add(WAL_ROW_OVERHEAD + key_len)
                    .saturating_add(WAL_VALUE_HEADER + val.len());
            }
            MutationAction::Delete => {
                budget = budget.saturating_add(WAL_ROW_OVERHEAD + key_len);
            }
            MutationAction::Check => {}
        }
    }
    Ok(budget)
}

fn preflight_batch(ops: &[Mutation]) -> Result<usize, BrokerError> {
    let wal_bytes = estimate_batch_wal_bytes(ops)?;
    check_size(wal_bytes, MAX_WAL_FRAME_BYTES)?;
    Ok(wal_bytes)
}

// -----------------------------------------------------------------------------
// Row keys & prefixes in `NS_SESSION = 4`
// -----------------------------------------------------------------------------

pub fn session_partition(client_id: &str) -> PartitionKey {
    PartitionKey::new(NS_SESSION, Bytes::copy_from_slice(client_id.as_bytes()))
}

pub fn root_key(table: TableId, client_id: &str) -> Key {
    Key::new(
        table,
        NS_SESSION,
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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
        client_id.as_bytes().to_vec(),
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

fn gen_kind_row_range(generation: Uuid, kind: u8) -> (Bytes, Bytes) {
    let mut start = BytesMut::with_capacity(18);
    start.put_u8(TAG_GEN);
    start.put_slice(generation.as_bytes());
    start.put_u8(kind);
    let start = start.freeze();
    let end = prefix_successor(&start);
    (start, end)
}

fn inflight_chunk_row_range(generation: Uuid, packet_id: u16) -> (Bytes, Bytes) {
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

fn parse_subscription_filter(row: &[u8], expected_gen: Uuid) -> Result<String, BrokerError> {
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

fn parse_cursor_stream_id(row: &[u8], expected_gen: Uuid) -> Result<StreamId, BrokerError> {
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

fn parse_inflight_packet_id(row: &[u8], expected_gen: Uuid) -> Result<u16, BrokerError> {
    if row.len() != 20 || row[0] != TAG_GEN || row[17] != KIND_INFLIGHT {
        return Err(corrupt("invalid inflight row key"));
    }
    if &row[1..17] != expected_gen.as_bytes() {
        return Err(corrupt("inflight row key generation mismatch"));
    }
    Ok(u16::from_be_bytes([row[18], row[19]]))
}

fn parse_inflight_chunk_idx(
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

// -----------------------------------------------------------------------------
// Versioned binary value codecs (`CODEC_VERSION = 1`)
// -----------------------------------------------------------------------------

fn take_uuid(src: &mut Bytes) -> Option<Uuid> {
    let id = Uuid::from_u128(src.try_get_u128().ok()?);
    (!id.is_nil()).then_some(id)
}

fn take_opt_u64(src: &mut Bytes) -> Option<Option<u64>> {
    match src.try_get_u8().ok()? {
        0 => Some(None),
        1 => Some(Some(src.try_get_u64().ok()?)),
        _ => None,
    }
}

fn put_opt_u64(buf: &mut BytesMut, val: Option<u64>) {
    match val {
        None => buf.put_u8(0),
        Some(v) => {
            buf.put_u8(1);
            buf.put_u64(v);
        }
    }
}

/// Will attachment summary stored inside [`SessionRoot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachedWill {
    pub will_id: Uuid,
    pub delay_secs: u32,
    pub closed_at_ms: Option<u64>,
    pub due_at_ms: Option<u64>,
}

/// Authoritative per-ClientID session root stored at RowKey `b"s"` in `NS_SESSION = 4`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionRoot {
    pub generation: Uuid,
    pub session_epoch: u64,
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
    pub connected: bool,
    pub expiry_secs: u32,
    pub disconnected_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub active_will: Option<AttachedWill>,
}

impl SessionRoot {
    pub fn validate(&self) -> Result<(), BrokerError> {
        if self.generation.is_nil() || self.session_epoch == 0 {
            return Err(corrupt("invalid SessionRoot generation or epoch"));
        }
        if self.connected {
            if self.disconnected_at_ms != 0 || self.expires_at_ms.is_some() {
                return Err(corrupt("connected SessionRoot carries disconnect/expiry"));
            }
            if let Some(w) = &self.active_will
                && (w.will_id.is_nil() || w.closed_at_ms.is_some() || w.due_at_ms.is_some())
            {
                return Err(corrupt("connected SessionRoot carries closed/due Will"));
            }
        } else if let Some(w) = &self.active_will
            && (w.will_id.is_nil()
                || w.closed_at_ms != Some(self.disconnected_at_ms)
                || w.due_at_ms.is_none())
        {
            return Err(corrupt("disconnected SessionRoot Will invariant violated"));
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        self.validate()?;
        let cap = if self.active_will.is_some() { 109 } else { 72 };
        let mut buf = BytesMut::with_capacity(cap);
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(self.generation.as_bytes());
        buf.put_u64(self.session_epoch);
        buf.put_i32(self.broker_id);
        buf.put_u64(self.incarnation_id);
        buf.put_u64(self.conn_id);
        buf.put_u8(u8::from(self.connected));
        buf.put_u32(self.expiry_secs);
        buf.put_u64(self.disconnected_at_ms);
        put_opt_u64(&mut buf, self.expires_at_ms);
        match &self.active_will {
            None => buf.put_u8(0),
            Some(w) => {
                buf.put_u8(1);
                buf.put_slice(w.will_id.as_bytes());
                buf.put_u32(w.delay_secs);
                put_opt_u64(&mut buf, w.closed_at_ms);
                put_opt_u64(&mut buf, w.due_at_ms);
            }
        }
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let generation = take_uuid(&mut src)?;
            let session_epoch = src.try_get_u64().ok()?;
            let broker_id = src.try_get_i32().ok()?;
            let incarnation_id = src.try_get_u64().ok()?;
            let conn_id = src.try_get_u64().ok()?;
            let connected = match src.try_get_u8().ok()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let expiry_secs = src.try_get_u32().ok()?;
            let disconnected_at_ms = src.try_get_u64().ok()?;
            let expires_at_ms = take_opt_u64(&mut src)?;
            let active_will = match src.try_get_u8().ok()? {
                0 => None,
                1 => Some(AttachedWill {
                    will_id: take_uuid(&mut src)?,
                    delay_secs: src.try_get_u32().ok()?,
                    closed_at_ms: take_opt_u64(&mut src)?,
                    due_at_ms: take_opt_u64(&mut src)?,
                }),
                _ => return None,
            };
            if !src.is_empty() {
                return None;
            }
            Some(Self {
                generation,
                session_epoch,
                broker_id,
                incarnation_id,
                conn_id,
                connected,
                expiry_secs,
                disconnected_at_ms,
                expires_at_ms,
                active_will,
            })
        };
        let root = decode_inner().ok_or_else(|| corrupt("malformed SessionRoot KV record"))?;
        root.validate()?;
        Ok(root)
    }
}

/// Authoritative Will lifecycle decision stored at RowKey `b"w" || will_id` in `NS_SESSION = 4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WillDecision {
    Armed {
        generation: Uuid,
        session_epoch: u64,
        delay_secs: u32,
    },
    Waiting {
        generation: Uuid,
        session_epoch: u64,
        delay_secs: u32,
        closed_at_ms: u64,
        due_at_ms: u64,
    },
    Ready {
        generation: Uuid,
        session_epoch: u64,
        closed_at_ms: u64,
        due_at_ms: u64,
    },
    Cancelled {
        generation: Uuid,
        session_epoch: u64,
    },
    Aborted {
        aborted_at_ms: u64,
    },
}

impl WillDecision {
    pub fn encode(&self, will_id: Uuid) -> Result<Bytes, BrokerError> {
        if will_id.is_nil() {
            return Err(corrupt("nil will_id in WillDecision"));
        }
        let mut buf = BytesMut::with_capacity(64);
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(will_id.as_bytes());
        match *self {
            Self::Armed {
                generation,
                session_epoch,
                delay_secs,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Armed WillDecision"));
                }
                buf.put_u8(1);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
                buf.put_u32(delay_secs);
            }
            Self::Waiting {
                generation,
                session_epoch,
                delay_secs,
                closed_at_ms,
                due_at_ms,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Waiting WillDecision"));
                }
                buf.put_u8(2);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
                buf.put_u32(delay_secs);
                buf.put_u64(closed_at_ms);
                buf.put_u64(due_at_ms);
            }
            Self::Ready {
                generation,
                session_epoch,
                closed_at_ms,
                due_at_ms,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Ready WillDecision"));
                }
                buf.put_u8(3);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
                buf.put_u64(closed_at_ms);
                buf.put_u64(due_at_ms);
            }
            Self::Cancelled {
                generation,
                session_epoch,
            } => {
                if generation.is_nil() || session_epoch == 0 {
                    return Err(corrupt("invalid Cancelled WillDecision"));
                }
                buf.put_u8(4);
                buf.put_slice(generation.as_bytes());
                buf.put_u64(session_epoch);
            }
            Self::Aborted { aborted_at_ms } => {
                buf.put_u8(5);
                buf.put_u64(aborted_at_ms);
            }
        }
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes, expected_will_id: Uuid) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION || take_uuid(&mut src)? != expected_will_id {
                return None;
            }
            let out = match src.try_get_u8().ok()? {
                1 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    let delay_secs = src.try_get_u32().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Armed {
                        generation,
                        session_epoch,
                        delay_secs,
                    }
                }
                2 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    let delay_secs = src.try_get_u32().ok()?;
                    let closed_at_ms = src.try_get_u64().ok()?;
                    let due_at_ms = src.try_get_u64().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Waiting {
                        generation,
                        session_epoch,
                        delay_secs,
                        closed_at_ms,
                        due_at_ms,
                    }
                }
                3 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    let closed_at_ms = src.try_get_u64().ok()?;
                    let due_at_ms = src.try_get_u64().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Ready {
                        generation,
                        session_epoch,
                        closed_at_ms,
                        due_at_ms,
                    }
                }
                4 => {
                    let generation = take_uuid(&mut src)?;
                    let session_epoch = src.try_get_u64().ok()?;
                    if session_epoch == 0 {
                        return None;
                    }
                    Self::Cancelled {
                        generation,
                        session_epoch,
                    }
                }
                5 => Self::Aborted {
                    aborted_at_ms: src.try_get_u64().ok()?,
                },
                _ => return None,
            };
            src.is_empty().then_some(out)
        };
        decode_inner().ok_or_else(|| corrupt("malformed WillDecision KV record"))
    }
}

/// Durable tombstone indicating dead generation `generation` needs bounded child purge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PurgeMarker {
    pub generation: Uuid,
    pub created_at_ms: u64,
}

impl PurgeMarker {
    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        if self.generation.is_nil() {
            return Err(corrupt("nil generation in PurgeMarker"));
        }
        let mut buf = BytesMut::with_capacity(25);
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(self.generation.as_bytes());
        buf.put_u64(self.created_at_ms);
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes, expected_generation: Uuid) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let generation = take_uuid(&mut src)?;
            if generation != expected_generation {
                return None;
            }
            let created_at_ms = src.try_get_u64().ok()?;
            src.is_empty().then_some(Self {
                generation,
                created_at_ms,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed PurgeMarker KV record"))
    }
}

pub fn encode_subscription(sub: &DurableSub) -> Result<Bytes, BrokerError> {
    if sub.max_qos > 2 || sub.retain_handling > 2 {
        return Err(corrupt("invalid DurableSub QoS or retain_handling"));
    }
    let mut buf = BytesMut::with_capacity(22);
    buf.put_u8(CODEC_VERSION);
    buf.put_u8(sub.max_qos);
    let flags = u8::from(sub.no_local) | (u8::from(sub.retain_as_published) << 1);
    buf.put_u8(flags);
    buf.put_u8(sub.retain_handling);
    match sub.sub_id {
        None => buf.put_u8(0),
        Some(id) => {
            buf.put_u8(1);
            buf.put_u32(id);
        }
    }
    buf.put_u64(sub.subscribed_at_ms);
    Ok(buf.freeze())
}

pub fn decode_subscription(mut src: Bytes) -> Result<DurableSub, BrokerError> {
    let mut decode_inner = || -> Option<DurableSub> {
        if src.try_get_u8().ok()? != CODEC_VERSION {
            return None;
        }
        let max_qos = src.try_get_u8().ok()?;
        let flags = src.try_get_u8().ok()?;
        let retain_handling = src.try_get_u8().ok()?;
        if max_qos > 2 || (flags & !0x03) != 0 || retain_handling > 2 {
            return None;
        }
        let sub_id = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(src.try_get_u32().ok()?),
            _ => return None,
        };
        let subscribed_at_ms = src.try_get_u64().ok()?;
        src.is_empty().then_some(DurableSub {
            max_qos,
            no_local: (flags & 0x01) != 0,
            retain_as_published: (flags & 0x02) != 0,
            retain_handling,
            sub_id,
            subscribed_at_ms,
        })
    };
    decode_inner().ok_or_else(|| corrupt("malformed SubscriptionRecord KV record"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorRecord {
    pub ack_offset: u64,
    pub updated_at_ms: u64,
}

impl CursorRecord {
    pub fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(17);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.ack_offset);
        buf.put_u64(self.updated_at_ms);
        buf.freeze()
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let ack_offset = src.try_get_u64().ok()?;
            let updated_at_ms = src.try_get_u64().ok()?;
            src.is_empty().then_some(Self {
                ack_offset,
                updated_at_ms,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed CursorRecord KV record"))
    }
}

pub type FilterFloorRecord = CursorRecord;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InflightPayloadStorage {
    Inline(Bytes),
    Chunked {
        inflight_nonce: Uuid,
        chunk_count: u32,
        total_payload_len: u32,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightOutManifest {
    pub step: InflightStep,
    pub qos: u8,
    pub retain: bool,
    pub stream_id: Option<StreamId>,
    pub offset: u64,
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub sub_ids: Vec<u32>,
    pub storage: InflightPayloadStorage,
}

impl InflightOutManifest {
    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        if self.qos != 1 && self.qos != 2 {
            return Err(corrupt("invalid InflightOut QoS"));
        }
        let mut buf = BytesMut::with_capacity(64);
        buf.put_u8(CODEC_VERSION);
        buf.put_u8(self.step as u8);
        buf.put_u8(self.qos);
        buf.put_u8(u8::from(self.retain));
        match self.stream_id {
            None => buf.put_u8(0),
            Some(sid) => {
                buf.put_u8(1);
                buf.put_u32(sid.0);
            }
        }
        buf.put_u64(self.offset);
        if self.step == InflightStep::PubrelSent {
            return Ok(buf.freeze());
        }
        check_size(self.topic.len(), MAX_TOPIC_BYTES)?;
        let topic_len =
            u16::try_from(self.topic.len()).map_err(|_| corrupt("inflight topic overflow"))?;
        let encoded_metadata = self.metadata.encode();
        let metadata_len = u32::try_from(encoded_metadata.len())
            .map_err(|_| corrupt("inflight metadata overflow"))?;
        let sub_ids_count =
            u16::try_from(self.sub_ids.len()).map_err(|_| corrupt("inflight sub_ids overflow"))?;
        buf.put_u16(topic_len);
        buf.put_slice(self.topic.as_bytes());
        buf.put_u32(metadata_len);
        buf.put_slice(&encoded_metadata);
        buf.put_u16(sub_ids_count);
        for &sid in &self.sub_ids {
            buf.put_u32(sid);
        }
        match &self.storage {
            InflightPayloadStorage::Inline(payload) => {
                let payload_len = u32::try_from(payload.len())
                    .map_err(|_| corrupt("inflight payload overflow"))?;
                buf.put_u8(0);
                buf.put_u32(payload_len);
                buf.put_slice(payload);
            }
            InflightPayloadStorage::Chunked {
                inflight_nonce,
                chunk_count,
                total_payload_len,
            } => {
                if inflight_nonce.is_nil()
                    || *chunk_count == 0
                    || (*chunk_count as usize) > MAX_INFLIGHT_CHUNKS
                {
                    return Err(corrupt("invalid chunked InflightOut manifest"));
                }
                buf.put_u8(1);
                buf.put_slice(inflight_nonce.as_bytes());
                buf.put_u32(*chunk_count);
                buf.put_u32(*total_payload_len);
            }
        }
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let step = match src.try_get_u8().ok()? {
                1 => InflightStep::PublishSent,
                2 => InflightStep::PubrelSent,
                _ => return None,
            };
            let qos = src.try_get_u8().ok()?;
            if qos != 1 && qos != 2 {
                return None;
            }
            let retain = match src.try_get_u8().ok()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let stream_id = match src.try_get_u8().ok()? {
                0 => None,
                1 => Some(StreamId(src.try_get_u32().ok()?)),
                _ => return None,
            };
            let offset = src.try_get_u64().ok()?;
            if step == InflightStep::PubrelSent {
                return src.is_empty().then_some(Self {
                    step,
                    qos,
                    retain,
                    stream_id,
                    offset,
                    topic: String::new(),
                    metadata: MqttRecordMetadata::default(),
                    sub_ids: Vec::new(),
                    storage: InflightPayloadStorage::Inline(Bytes::new()),
                });
            }
            let topic_len = src.try_get_u16().ok()? as usize;
            let topic = std::str::from_utf8(src.get(..topic_len)?).ok()?.to_owned();
            src.advance(topic_len);
            let metadata_len = src.try_get_u32().ok()? as usize;
            let raw_metadata = src.get(..metadata_len)?;
            let metadata = MqttRecordMetadata::decode(raw_metadata)?;
            if metadata.encode() != raw_metadata {
                return None;
            }
            src.advance(metadata_len);
            let sub_ids_count = src.try_get_u16().ok()? as usize;
            let mut sub_ids = Vec::with_capacity(sub_ids_count);
            for _ in 0..sub_ids_count {
                sub_ids.push(src.try_get_u32().ok()?);
            }
            let storage = match src.try_get_u8().ok()? {
                0 => {
                    let payload_len = src.try_get_u32().ok()? as usize;
                    if src.len() != payload_len {
                        return None;
                    }
                    InflightPayloadStorage::Inline(src.split_to(payload_len))
                }
                1 => {
                    let inflight_nonce = take_uuid(&mut src)?;
                    let chunk_count = src.try_get_u32().ok()?;
                    let total_payload_len = src.try_get_u32().ok()?;
                    if chunk_count == 0
                        || (chunk_count as usize) > MAX_INFLIGHT_CHUNKS
                        || !src.is_empty()
                    {
                        return None;
                    }
                    InflightPayloadStorage::Chunked {
                        inflight_nonce,
                        chunk_count,
                        total_payload_len,
                    }
                }
                _ => return None,
            };
            src.is_empty().then_some(Self {
                step,
                qos,
                retain,
                stream_id,
                offset,
                topic,
                metadata,
                sub_ids,
                storage,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed InflightOutManifest KV record"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightChunkRecord {
    pub inflight_nonce: Uuid,
    pub chunk_bytes: Bytes,
}

impl InflightChunkRecord {
    pub fn encode(&self) -> Result<Bytes, BrokerError> {
        if self.inflight_nonce.is_nil() || self.chunk_bytes.len() > INFLIGHT_CHUNK_BYTES {
            return Err(corrupt("invalid InflightChunkRecord"));
        }
        let mut buf = BytesMut::with_capacity(17 + self.chunk_bytes.len());
        buf.put_u8(CODEC_VERSION);
        buf.put_slice(self.inflight_nonce.as_bytes());
        buf.put_slice(&self.chunk_bytes);
        Ok(buf.freeze())
    }

    pub fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let decode_inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let inflight_nonce = take_uuid(&mut src)?;
            if src.len() > INFLIGHT_CHUNK_BYTES {
                return None;
            }
            Some(Self {
                inflight_nonce,
                chunk_bytes: src,
            })
        };
        decode_inner().ok_or_else(|| corrupt("malformed InflightChunkRecord KV record"))
    }
}

pub fn encode_qos2_in(marker: &InflightIn) -> Result<Bytes, BrokerError> {
    if marker.session_epoch == 0 {
        return Err(corrupt("zero session_epoch in Qos2InRecord"));
    }
    if let Some(intent) = &marker.retain_intent
        && intent.op_id.is_nil()
    {
        return Err(corrupt("nil retain_intent op_id in Qos2InRecord"));
    }
    let mut buf = BytesMut::with_capacity(55);
    buf.put_u8(CODEC_VERSION);
    buf.put_u32(marker.stream_id.0);
    buf.put_u64(marker.offset);
    buf.put_u64(marker.session_epoch);
    buf.put_u8(marker.stage as u8);
    match &marker.retain_intent {
        None => buf.put_u8(0),
        Some(intent) => {
            buf.put_u8(1);
            buf.put_slice(intent.op_id.as_bytes());
            buf.put_u64(intent.timestamp_ms);
            buf.put_u64(intent.observed_rev);
        }
    }
    Ok(buf.freeze())
}

pub fn decode_qos2_in(mut src: Bytes) -> Result<InflightIn, BrokerError> {
    let mut decode_inner = || -> Option<InflightIn> {
        if src.try_get_u8().ok()? != CODEC_VERSION {
            return None;
        }
        let stream_id = StreamId(src.try_get_u32().ok()?);
        let offset = src.try_get_u64().ok()?;
        let session_epoch = src.try_get_u64().ok()?;
        if session_epoch == 0 {
            return None;
        }
        let stage = match src.try_get_u8().ok()? {
            0 => Qos2Stage::Reserved,
            1 => Qos2Stage::Published,
            2 => Qos2Stage::Completed,
            _ => return None,
        };
        let retain_intent = match src.try_get_u8().ok()? {
            0 => None,
            1 => Some(RetainedIntent {
                op_id: take_uuid(&mut src)?,
                timestamp_ms: src.try_get_u64().ok()?,
                observed_rev: src.try_get_u64().ok()?,
            }),
            _ => return None,
        };
        src.is_empty().then_some(InflightIn {
            stream_id,
            offset,
            session_epoch,
            stage,
            retain_intent,
        })
    };
    decode_inner().ok_or_else(|| corrupt("malformed Qos2InRecord KV record"))
}

// -----------------------------------------------------------------------------
// SessionStore
// -----------------------------------------------------------------------------

/// Partition KV store for `NS_SESSION = 4`.
#[derive(Clone)]
pub struct SessionStore {
    kv: Option<PartitionClient>,
    table: TableId,
}

impl SessionStore {
    pub fn new(kv: PartitionClient, table: TableId) -> Arc<Self> {
        Arc::new(Self {
            kv: Some(kv),
            table,
        })
    }

    pub fn disabled(table: TableId) -> Arc<Self> {
        Arc::new(Self { kv: None, table })
    }

    pub async fn from_context(ctx: &BrokerContext) -> Result<Arc<Self>, BrokerError> {
        let cfg = &ctx.config;
        let table = TableId(cfg.mqtt_retained_table_id);
        if cfg
            .mqtt_server_reference
            .as_ref()
            .is_some_and(|s| !s.is_empty())
        {
            return Ok(Self::disabled(table));
        }
        let kv = ctx.kv.clone().ok_or_else(|| {
            InvalidConfigSnafu {
                message: "serving MQTT requires [partition] or [local_kv] for session state",
            }
            .build()
        })?;
        let covered = if let Some(local) = &cfg.local_kv {
            covers_mqtt_objects(table, [&local.range])
        } else if let Some(partition) = &cfg.partition {
            let directory = partition.managers.directory().await?;
            let ranges = directory
                .map
                .tables
                .get(&table.0)
                .into_iter()
                .flatten()
                .filter(|spec| {
                    let id = &spec.range.id.0;
                    directory.map.routes.contains_key(id)
                        || directory.pending.contains_key(id)
                        || directory.transfers.contains_key(id)
                })
                .map(|spec| &spec.range);
            covers_mqtt_objects(table, ranges)
        } else {
            false
        };
        if !covered {
            return InvalidConfigSnafu {
                message: format!(
                    "provision MQTT object table {} covering namespaces 1..={NS_SESSION}",
                    table.0
                ),
            }
            .fail();
        }
        Ok(Self::new(kv, table))
    }

    pub fn table(&self) -> TableId {
        self.table
    }

    pub fn is_enabled(&self) -> bool {
        self.kv.is_some()
    }

    pub fn client(&self) -> Result<&PartitionClient, BrokerError> {
        self.kv.as_ref().ok_or_else(|| {
            InvalidConfigSnafu {
                message: "redirect-only MQTT listener has no session KV client",
            }
            .build()
        })
    }

    pub fn validate_client_id(client_id: &str) -> Result<(), BrokerError> {
        check_size(client_id.len(), MAX_CLIENT_ID_BYTES)?;
        if client_id.is_empty() || client_id.contains('\0') {
            return Err(corrupt("invalid MQTT ClientID"));
        }
        Ok(())
    }

    /// Submit one preflighted KV `write_batch`, returning the raw `KvError` so callers
    /// can inspect `Conflict { index }` and `UnknownOutcome`.
    pub async fn write_once(&self, op_id: Uuid, ops: &[Mutation]) -> Result<u64, KvError> {
        if preflight_batch(ops).is_err() {
            return Err(broker_kv::InvalidSnafu {
                reason: "session KV batch exceeds WAL frame or key limit",
            }
            .build());
        }
        let kv = self
            .kv
            .as_ref()
            .ok_or_else(|| broker_kv::UnavailableSnafu.build())?;
        kv.write_batch(op_id, ops).await
    }

    /// Submit a preflighted KV `write_batch` with 1 idempotent retry on `UnknownOutcome`.
    pub async fn write_with_idempotent_retry(
        &self,
        op_id: Uuid,
        ops: &[Mutation],
    ) -> Result<u64, KvError> {
        if preflight_batch(ops).is_err() {
            return Err(broker_kv::InvalidSnafu {
                reason: "session KV batch exceeds WAL frame or key limit",
            }
            .build());
        }
        let kv = self
            .kv
            .as_ref()
            .ok_or_else(|| broker_kv::UnavailableSnafu.build())?;
        match kv.write_batch(op_id, ops).await {
            Err(KvError::UnknownOutcome { .. }) => kv.write_batch(op_id, ops).await,
            other => other,
        }
    }

    pub async fn get_root(
        &self,
        client_id: &str,
    ) -> Result<Option<(SessionRoot, u64)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some(rec) = self.client()?.get(&root_key(self.table, client_id)).await? else {
            return Ok(None);
        };
        Ok(Some((SessionRoot::decode(rec.value)?, rec.revision)))
    }

    pub async fn get_will_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
    ) -> Result<Option<(WillDecision, u64)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some(rec) = self
            .client()?
            .get(&will_decision_key(self.table, client_id, will_id))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some((
            WillDecision::decode(rec.value, will_id)?,
            rec.revision,
        )))
    }

    pub async fn get_purge_marker(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Option<(PurgeMarker, u64)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some(rec) = self
            .client()?
            .get(&purge_marker_key(self.table, client_id, generation))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some((
            PurgeMarker::decode(rec.value, generation)?,
            rec.revision,
        )))
    }

    /// Scan every row in `[start, end)` for `client_id` using `Scan::RowRange`, restarting
    /// cleanly from `[last_seen_row, 0x00]..end` whenever `StaleCursor` occurs.
    pub async fn scan_row_range_all(
        &self,
        client_id: &str,
        start: Bytes,
        end: Bytes,
        limit: PageLimit,
    ) -> Result<Vec<(Key, Record)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let kv = self.client()?;
        let partition = session_partition(client_id);
        let mut out = Vec::new();
        let mut cur_start = start;
        let mut cursor = None;
        let mut restarts = 0usize;

        loop {
            if cur_start >= end {
                break;
            }
            let query = Query {
                table: self.table,
                scan: Scan::RowRange {
                    partition: partition.clone(),
                    start: cur_start.clone(),
                    end: end.clone(),
                },
            };
            match kv.scan(query, limit, cursor.take()).await {
                Ok(page) => {
                    if let Some((last_key, _)) = page.rows.last() {
                        let mut next_start = BytesMut::with_capacity(last_key.row.len() + 1);
                        next_start.put_slice(&last_key.row);
                        next_start.put_u8(0);
                        cur_start = next_start.freeze();
                    }
                    out.extend(page.rows);
                    match page.next {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
                Err(KvError::StaleCursor { .. }) => {
                    restarts += 1;
                    if restarts > MAX_STALE_CURSOR_RESTARTS {
                        return Err(broker_kv::StaleCursorSnafu.build().into());
                    }
                    cursor = None;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // Generation-scoped child-state operations (zero SQL, Check(b"s") fenced)
    // -------------------------------------------------------------------------

    pub async fn list_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(String, DurableSub)>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_SUB);
        let rows = self
            .scan_row_range_all(client_id, start, end, PageLimit::default())
            .await?;
        let mut subs = Vec::with_capacity(rows.len());
        for (k, rec) in rows {
            let filter = parse_subscription_filter(&k.row, generation)?;
            let sub = decode_subscription(rec.value)?;
            subs.push((filter, sub));
        }
        Ok(subs)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn persist_subscribe_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        subs: &[(String, DurableSub)],
        cursors: &[(StreamId, u64)],
        filter_floors: &[(String, StreamId, u64)],
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        if subs.is_empty() && cursors.is_empty() && filter_floors.is_empty() {
            return Ok(true);
        }
        let rkey = root_key(self.table, client_id);

        // 1. Write subscriptions in bounded fenced chunks.
        let mut sub_idx = 0usize;
        while sub_idx < subs.len() {
            let mut ops = vec![Mutation::check(
                rkey.clone(),
                Condition::Revision(lease_rev),
            )];
            while sub_idx < subs.len() && ops.len() < MAX_SESSION_BATCH_OPS {
                let (filter, sub) = &subs[sub_idx];
                check_size(filter.len(), MAX_TOPIC_BYTES)?;
                let m = Mutation::put(
                    subscription_key(self.table, client_id, generation, filter),
                    encode_subscription(sub)?,
                );
                ops.push(m);
                let wal_bytes = estimate_batch_wal_bytes(&ops)?;
                if wal_bytes > SESSION_BATCH_TARGET_WAL_BYTES && ops.len() > 2 {
                    ops.pop();
                    break;
                }
                check_size(wal_bytes, MAX_WAL_FRAME_BYTES)?;
                sub_idx += 1;
            }
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => {}
                Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                Err(e) => return Err(e.into()),
            }
        }

        // 2. Write monotonic initial cursors.
        if !cursors.is_empty()
            && !self
                .upsert_cursors_monotonic(client_id, generation, lease_rev, cursors, now_ms)
                .await?
        {
            return Ok(false);
        }

        // 3. Write monotonic filter floors (same CAS-max pattern as cursors).
        if !filter_floors.is_empty()
            && !self
                .upsert_filter_floors_monotonic(
                    client_id,
                    generation,
                    lease_rev,
                    filter_floors,
                    now_ms,
                )
                .await?
        {
            return Ok(false);
        }

        Ok(true)
    }

    pub async fn delete_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        filters: &[String],
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        if filters.is_empty() {
            return Ok(true);
        }
        let rkey = root_key(self.table, client_id);
        let mut idx = 0usize;
        while idx < filters.len() {
            let mut ops = vec![Mutation::check(
                rkey.clone(),
                Condition::Revision(lease_rev),
            )];
            while idx < filters.len() && ops.len() < MAX_SESSION_BATCH_OPS {
                let f = &filters[idx];
                check_size(f.len(), MAX_TOPIC_BYTES)?;
                ops.push(Mutation::delete(subscription_key(
                    self.table, client_id, generation, f,
                )));
                let wal_bytes = estimate_batch_wal_bytes(&ops)?;
                if wal_bytes > SESSION_BATCH_TARGET_WAL_BYTES && ops.len() > 2 {
                    ops.pop();
                    break;
                }
                check_size(wal_bytes, MAX_WAL_FRAME_BYTES)?;
                idx += 1;
            }
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => {}
                Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(true)
    }

    pub async fn list_cursors(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<HashMap<StreamId, u64>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_CURSOR);
        let rows = self
            .scan_row_range_all(client_id, start, end, PageLimit::default())
            .await?;
        let mut cursors = HashMap::with_capacity(rows.len());
        for (k, rec) in rows {
            let sid = parse_cursor_stream_id(&k.row, generation)?;
            let parsed = CursorRecord::decode(rec.value)?;
            cursors.insert(sid, parsed.ack_offset);
        }
        Ok(cursors)
    }

    pub async fn has_cursor(
        &self,
        client_id: &str,
        generation: Uuid,
        stream_id: StreamId,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        Ok(self
            .client()?
            .get(&cursor_key(self.table, client_id, generation, stream_id))
            .await?
            .is_some())
    }

    /// Monotonically advance `(stream_id, ack_offset)` rows fenced by `Check(b"s", lease_rev)`.
    /// Retries on child-row conflicts by merging `max(kv, local)` so reordered retries can never rewind.
    pub async fn upsert_cursors_monotonic(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        updates: &[(StreamId, u64)],
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        if updates.is_empty() {
            return Ok(true);
        }
        let mut merged: HashMap<StreamId, u64> = HashMap::with_capacity(updates.len());
        for &(sid, off) in updates {
            merged
                .entry(sid)
                .and_modify(|cur| *cur = (*cur).max(off))
                .or_insert(off);
        }
        let items: Vec<(StreamId, u64)> = merged.into_iter().collect();
        let rkey = root_key(self.table, client_id);
        let kv = self.client()?;

        for chunk in items.chunks(256) {
            let keys: Vec<Key> = chunk
                .iter()
                .map(|&(sid, _)| cursor_key(self.table, client_id, generation, sid))
                .collect();
            for attempt in 0..MAX_CURSOR_CONFLICT_RETRIES {
                let existing = kv.multi_get(&keys).await?;
                let mut ops = Vec::with_capacity(1 + chunk.len());
                ops.push(Mutation::check(
                    rkey.clone(),
                    Condition::Revision(lease_rev),
                ));
                for ((&(_, target_off), key), cur) in chunk.iter().zip(&keys).zip(existing) {
                    match cur {
                        Some(rec) => {
                            let parsed = CursorRecord::decode(rec.value)?;
                            if target_off <= parsed.ack_offset {
                                continue;
                            }
                            let val = CursorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(
                                Mutation::put(key.clone(), val)
                                    .when(Condition::Revision(rec.revision)),
                            );
                        }
                        None => {
                            let val = CursorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(Mutation::put(key.clone(), val).when(Condition::Absent));
                        }
                    }
                }
                if ops.len() == 1 {
                    // Nothing to advance, still verify session ownership.
                    let live = self
                        .get_root(client_id)
                        .await?
                        .is_some_and(|(_, rev)| rev == lease_rev);
                    return Ok(live);
                }
                match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                    Ok(_) => break,
                    Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                    Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CURSOR_CONFLICT_RETRIES => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(true)
    }

    pub async fn get_filter_floor(
        &self,
        client_id: &str,
        generation: Uuid,
        topic_filter: &str,
        stream_id: StreamId,
    ) -> Result<Option<u64>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let key = filter_floor_key(self.table, client_id, generation, topic_filter, stream_id)?;
        let Some(rec) = self.client()?.get(&key).await? else {
            return Ok(None);
        };
        Ok(Some(FilterFloorRecord::decode(rec.value)?.ack_offset))
    }

    async fn upsert_filter_floors_monotonic(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        floors: &[(String, StreamId, u64)],
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        let mut merged: HashMap<(String, StreamId), u64> = HashMap::with_capacity(floors.len());
        for (filter, sid, off) in floors {
            merged
                .entry((filter.clone(), *sid))
                .and_modify(|cur| *cur = (*cur).max(*off))
                .or_insert(*off);
        }
        let items: Vec<((String, StreamId), u64)> = merged.into_iter().collect();
        let rkey = root_key(self.table, client_id);
        let kv = self.client()?;

        for chunk in items.chunks(128) {
            let mut keys = Vec::with_capacity(chunk.len());
            for ((filter, sid), _) in chunk {
                keys.push(filter_floor_key(
                    self.table, client_id, generation, filter, *sid,
                )?);
            }
            for attempt in 0..MAX_CURSOR_CONFLICT_RETRIES {
                let existing = kv.multi_get(&keys).await?;
                let mut ops = Vec::with_capacity(1 + chunk.len());
                ops.push(Mutation::check(
                    rkey.clone(),
                    Condition::Revision(lease_rev),
                ));
                for ((&(_, target_off), key), cur) in chunk.iter().zip(&keys).zip(existing) {
                    match cur {
                        Some(rec) => {
                            let parsed = FilterFloorRecord::decode(rec.value)?;
                            if target_off <= parsed.ack_offset {
                                continue;
                            }
                            let val = FilterFloorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(
                                Mutation::put(key.clone(), val)
                                    .when(Condition::Revision(rec.revision)),
                            );
                        }
                        None => {
                            let val = FilterFloorRecord {
                                ack_offset: target_off,
                                updated_at_ms: now_ms,
                            }
                            .encode();
                            ops.push(Mutation::put(key.clone(), val).when(Condition::Absent));
                        }
                    }
                }
                if ops.len() == 1 {
                    let live = self
                        .get_root(client_id)
                        .await?
                        .is_some_and(|(_, rev)| rev == lease_rev);
                    return Ok(live);
                }
                match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                    Ok(_) => break,
                    Err(KvError::Conflict { index: 0, .. }) => return Ok(false),
                    Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CURSOR_CONFLICT_RETRIES => {
                        continue;
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(true)
    }

    pub async fn list_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(u16, InflightOut)>, BrokerError> {
        let (start, end) = gen_kind_row_range(generation, KIND_INFLIGHT);
        let rows = self
            .scan_row_range_all(
                client_id,
                start,
                end,
                PageLimit {
                    items: 64,
                    bytes: 1024 * 1024,
                },
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (k, rec) in rows {
            let packet_id = parse_inflight_packet_id(&k.row, generation)?;
            let manifest = InflightOutManifest::decode(rec.value)?;
            let payload = match manifest.storage {
                InflightPayloadStorage::Inline(bytes) => bytes,
                InflightPayloadStorage::Chunked {
                    inflight_nonce,
                    chunk_count,
                    total_payload_len,
                } => match self
                    .reassemble_inflight_chunks(
                        client_id,
                        generation,
                        packet_id,
                        inflight_nonce,
                        chunk_count,
                        total_payload_len,
                    )
                    .await
                {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        // Distinguish concurrent deletion/update of `I` (e.g. concurrent PUBACK)
                        // from genuine corruption by rechecking `I`'s revision.
                        let still_same = self
                            .client()?
                            .get(&k)
                            .await?
                            .is_some_and(|cur| cur.revision == rec.revision);
                        if !still_same {
                            continue;
                        }
                        return Err(err);
                    }
                },
            };
            out.push((
                packet_id,
                InflightOut {
                    step: manifest.step,
                    qos: manifest.qos,
                    retain: manifest.retain,
                    stream_id: manifest.stream_id,
                    offset: manifest.offset,
                    topic: manifest.topic,
                    metadata: manifest.metadata,
                    sub_ids: manifest.sub_ids,
                    payload,
                },
            ));
        }
        Ok(out)
    }

    async fn reassemble_inflight_chunks(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
        expected_nonce: Uuid,
        chunk_count: u32,
        total_payload_len: u32,
    ) -> Result<Bytes, BrokerError> {
        let (start, end) = inflight_chunk_row_range(generation, packet_id);
        let rows = self
            .scan_row_range_all(
                client_id,
                start,
                end,
                PageLimit {
                    items: 16,
                    bytes: 2 * 1024 * 1024,
                },
            )
            .await?;
        let mut assembled = BytesMut::with_capacity(total_payload_len as usize);
        let mut matched = 0u32;
        for (k, rec) in rows {
            let idx = parse_inflight_chunk_idx(&k.row, generation, packet_id)?;
            let chunk = InflightChunkRecord::decode(rec.value)?;
            if chunk.inflight_nonce != expected_nonce {
                continue;
            }
            if idx != matched {
                return Err(corrupt("missing or non-contiguous InflightChunkRecord"));
            }
            assembled.put_slice(&chunk.chunk_bytes);
            matched += 1;
        }
        if matched != chunk_count || assembled.len() != total_payload_len as usize {
            return Err(corrupt("incomplete chunked InflightOut payload"));
        }
        Ok(assembled.freeze())
    }

    /// Persist or update an outbound QoS 1/2 `InflightOut` record fenced by `Check(b"s", lease_rev)`.
    /// Uses 1 inline batch when `<= MAX_WAL_FRAME_BYTES`, or writes `512 KiB` `K` chunks before
    /// committing the manifest `I`. `PubrelSent` strips payload/metadata and deletes any `K` chunks.
    pub async fn upsert_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        rec: &InflightOut,
    ) -> Result<(bool, u64), BrokerError> {
        Self::validate_client_id(client_id)?;
        let rkey = root_key(self.table, client_id);
        let ikey = inflight_out_key(self.table, client_id, generation, packet_id);

        // If transitioning to `PubrelSent`, strip payload/metadata and delete any old chunks atomically.
        if rec.step == InflightStep::PubrelSent {
            let old_chunks = self
                .existing_inflight_chunk_count(client_id, generation, packet_id)
                .await?;
            let manifest = InflightOutManifest {
                step: InflightStep::PubrelSent,
                qos: rec.qos,
                retain: rec.retain,
                stream_id: rec.stream_id,
                offset: rec.offset,
                topic: String::new(),
                metadata: MqttRecordMetadata::default(),
                sub_ids: Vec::new(),
                storage: InflightPayloadStorage::Inline(Bytes::new()),
            };
            let mut ops = Vec::with_capacity(2 + old_chunks as usize);
            ops.push(Mutation::check(rkey, Condition::Revision(lease_rev)));
            ops.push(Mutation::put(ikey, manifest.encode()?));
            for idx in 0..old_chunks {
                ops.push(Mutation::delete(inflight_chunk_key(
                    self.table, client_id, generation, packet_id, idx,
                )));
            }
            return match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => Ok((true, 0)),
                Err(KvError::Conflict { index: 0, .. }) => Ok((false, 0)),
                Err(e) => Err(e.into()),
            };
        }

        // Fast path: try inline 1-batch encoding.
        let inline_manifest = InflightOutManifest {
            step: rec.step,
            qos: rec.qos,
            retain: rec.retain,
            stream_id: rec.stream_id,
            offset: rec.offset,
            topic: rec.topic.clone(),
            metadata: rec.metadata.clone(),
            sub_ids: rec.sub_ids.clone(),
            storage: InflightPayloadStorage::Inline(rec.payload.clone()),
        };
        let encoded_inline = inline_manifest.encode()?;
        let inline_ops = [
            Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
            Mutation::put(ikey.clone(), encoded_inline),
        ];
        if estimate_batch_wal_bytes(&inline_ops)? <= MAX_WAL_FRAME_BYTES {
            return match self
                .write_with_idempotent_retry(Uuid::new_v4(), &inline_ops)
                .await
            {
                Ok(_) => Ok((true, 0)),
                Err(KvError::Conflict { index: 0, .. }) => Ok((false, 0)),
                Err(e) => Err(e.into()),
            };
        }

        // Chunked path for oversized payloads (`> ~980 KiB` up to `32 MiB` / 64 chunks).
        let total_payload_len = u32::try_from(rec.payload.len()).map_err(|_| {
            MessageTooLargeSnafu {
                actual_bytes: rec.payload.len(),
                max_bytes: INFLIGHT_CHUNK_BYTES * MAX_INFLIGHT_CHUNKS,
            }
            .build()
        })?;
        let chunks: Vec<Bytes> = if rec.payload.is_empty() {
            vec![Bytes::new()]
        } else {
            let mut v = Vec::new();
            let mut off = 0usize;
            while off < rec.payload.len() {
                let end = (off + INFLIGHT_CHUNK_BYTES).min(rec.payload.len());
                v.push(rec.payload.slice(off..end));
                off = end;
            }
            v
        };
        if chunks.len() > MAX_INFLIGHT_CHUNKS {
            return MessageTooLargeSnafu {
                actual_bytes: rec.payload.len(),
                max_bytes: INFLIGHT_CHUNK_BYTES * MAX_INFLIGHT_CHUNKS,
            }
            .fail();
        }

        let nonce = Uuid::new_v4();
        let manifest = InflightOutManifest {
            step: rec.step,
            qos: rec.qos,
            retain: rec.retain,
            stream_id: rec.stream_id,
            offset: rec.offset,
            topic: rec.topic.clone(),
            metadata: rec.metadata.clone(),
            sub_ids: rec.sub_ids.clone(),
            storage: InflightPayloadStorage::Chunked {
                inflight_nonce: nonce,
                chunk_count: chunks.len() as u32,
                total_payload_len,
            },
        };
        // Preflight manifest before writing any chunks (e.g. if metadata itself > 1 MiB).
        let manifest_ops = [
            Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
            Mutation::put(ikey, manifest.encode()?),
        ];
        preflight_batch(&manifest_ops)?;

        for (idx, chunk) in chunks.iter().enumerate() {
            let chunk_rec = InflightChunkRecord {
                inflight_nonce: nonce,
                chunk_bytes: chunk.clone(),
            };
            let chunk_ops = [
                Mutation::check(rkey.clone(), Condition::Revision(lease_rev)),
                Mutation::put(
                    inflight_chunk_key(self.table, client_id, generation, packet_id, idx as u32),
                    chunk_rec.encode()?,
                ),
            ];
            match self
                .write_with_idempotent_retry(Uuid::new_v4(), &chunk_ops)
                .await
            {
                Ok(_) => {}
                Err(KvError::Conflict { index: 0, .. }) => return Ok((false, idx as u64)),
                Err(e) => return Err(e.into()),
            }
        }
        match self
            .write_with_idempotent_retry(Uuid::new_v4(), &manifest_ops)
            .await
        {
            Ok(_) => Ok((true, chunks.len() as u64)),
            Err(KvError::Conflict { index: 0, .. }) => Ok((false, chunks.len() as u64)),
            Err(e) => Err(e.into()),
        }
    }

    async fn existing_inflight_chunk_count(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
    ) -> Result<u32, BrokerError> {
        let Some(rec) = self
            .client()?
            .get(&inflight_out_key(
                self.table, client_id, generation, packet_id,
            ))
            .await?
        else {
            return Ok(0);
        };
        let manifest = InflightOutManifest::decode(rec.value)?;
        Ok(match manifest.storage {
            InflightPayloadStorage::Inline(_) => 0,
            InflightPayloadStorage::Chunked { chunk_count, .. } => chunk_count,
        })
    }

    pub async fn delete_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        let chunk_count = self
            .existing_inflight_chunk_count(client_id, generation, packet_id)
            .await?;
        let mut ops = Vec::with_capacity(2 + chunk_count as usize);
        ops.push(Mutation::check(
            root_key(self.table, client_id),
            Condition::Revision(lease_rev),
        ));
        ops.push(Mutation::delete(inflight_out_key(
            self.table, client_id, generation, packet_id,
        )));
        for idx in 0..chunk_count {
            ops.push(Mutation::delete(inflight_chunk_key(
                self.table, client_id, generation, packet_id, idx,
            )));
        }
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { index: 0, .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
    ) -> Result<Option<(InflightIn, u64)>, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some(rec) = self
            .client()?
            .get(&qos2_in_key(self.table, client_id, generation, packet_id))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some((decode_qos2_in(rec.value)?, rec.revision)))
    }

    pub async fn reserve_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<Qos2ReserveOutcome, BrokerError> {
        Self::validate_client_id(client_id)?;
        let qkey = qos2_in_key(self.table, client_id, generation, packet_id);
        let reserved = InflightIn {
            stream_id: StreamId(0),
            offset: 0,
            session_epoch,
            stage: Qos2Stage::Reserved,
            retain_intent: None,
        };
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::put(qkey, encode_qos2_in(&reserved)?).when(Condition::Absent),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(Qos2ReserveOutcome::Reserved),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2ReserveOutcome::EpochMismatch),
            Err(KvError::Conflict { index: 1, .. }) => {
                match self.get_qos2_in(client_id, generation, packet_id).await? {
                    Some((existing, _)) => Ok(Qos2ReserveOutcome::AlreadyExists(existing)),
                    None => Err(corrupt("QoS 2 marker disappeared after Absent conflict")),
                }
            }
            Err(e) => Err(e.into()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn commit_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        session_epoch: u64,
        packet_id: u16,
        stream_id: StreamId,
        offset: u64,
        stage: Qos2Stage,
        retain_intent: Option<RetainedIntent>,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        let marker = InflightIn {
            stream_id,
            offset,
            session_epoch,
            stage,
            retain_intent,
        };
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::put(
                qos2_in_key(self.table, client_id, generation, packet_id),
                encode_qos2_in(&marker)?,
            ),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { index: 0, .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn complete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some((mut marker, q_rev)) = self.get_qos2_in(client_id, generation, packet_id).await?
        else {
            let live = self
                .get_root(client_id)
                .await?
                .is_some_and(|(_, rev)| rev == lease_rev);
            return Ok(live);
        };
        marker.stage = Qos2Stage::Completed;
        marker.retain_intent = None;
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::put(
                qos2_in_key(self.table, client_id, generation, packet_id),
                encode_qos2_in(&marker)?,
            )
            .when(Condition::Revision(q_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { index: 0, .. }) => Ok(false),
            Err(KvError::Conflict { index: 1, .. }) => {
                // Concurrent update on same packet; re-check if already Completed.
                let done = self
                    .get_qos2_in(client_id, generation, packet_id)
                    .await?
                    .is_some_and(|(m, _)| m.stage == Qos2Stage::Completed);
                Ok(done)
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn update_qos2_retain_intent(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        retain_intent: RetainedIntent,
    ) -> Result<bool, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some((mut marker, q_rev)) = self.get_qos2_in(client_id, generation, packet_id).await?
        else {
            let live = self
                .get_root(client_id)
                .await?
                .is_some_and(|(_, rev)| rev == lease_rev);
            return Ok(live);
        };
        marker.retain_intent = Some(retain_intent);
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::put(
                qos2_in_key(self.table, client_id, generation, packet_id),
                encode_qos2_in(&marker)?,
            )
            .when(Condition::Revision(q_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(true),
            Err(KvError::Conflict { index: 0, .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn delete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
    ) -> Result<Qos2DeleteOutcome, BrokerError> {
        Self::validate_client_id(client_id)?;
        let qkey = qos2_in_key(self.table, client_id, generation, packet_id);
        let Some((_, q_rev)) = self.get_qos2_in(client_id, generation, packet_id).await? else {
            let live = self
                .get_root(client_id)
                .await?
                .is_some_and(|(_, rev)| rev == lease_rev);
            return Ok(if live {
                Qos2DeleteOutcome::NotFound
            } else {
                Qos2DeleteOutcome::EpochMismatch
            });
        };
        let ops = [
            Mutation::check(
                root_key(self.table, client_id),
                Condition::Revision(lease_rev),
            ),
            Mutation::delete(qkey).when(Condition::Revision(q_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) => Ok(Qos2DeleteOutcome::Deleted),
            Err(KvError::Conflict { index: 0, .. }) => Ok(Qos2DeleteOutcome::EpochMismatch),
            Err(KvError::Conflict { index: 1, .. }) => Ok(Qos2DeleteOutcome::NotFound),
            Err(e) => Err(e.into()),
        }
    }

    /// Drain all child rows (`b"g" || generation`) for a dead generation, then CAS-delete
    /// `b"x" || generation`. Returns total deleted child rows (or `Ok(0)` if already gone).
    pub async fn purge_generation(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<u64, BrokerError> {
        Self::validate_client_id(client_id)?;
        let Some((_marker, marker_rev)) = self.get_purge_marker(client_id, generation).await?
        else {
            return Ok(0);
        };
        // Safety invariant: never purge the currently active generation!
        if let Some((root, _)) = self.get_root(client_id).await?
            && root.generation == generation
        {
            return Err(corrupt(
                "PurgeMarker references currently live session generation",
            ));
        }

        let (start, end) = gen_row_range(generation);
        let kv = self.client()?;
        let partition = session_partition(client_id);
        let mut deleted_total = 0u64;
        let mut restarts = 0usize;

        loop {
            let query = Query {
                table: self.table,
                scan: Scan::RowRange {
                    partition: partition.clone(),
                    start: start.clone(),
                    end: end.clone(),
                },
            };
            let page = match kv
                .scan(
                    query,
                    PageLimit {
                        items: MAX_PURGE_BATCH_DELETES,
                        bytes: 1024 * 1024,
                    },
                    None,
                )
                .await
            {
                Ok(p) => p,
                Err(KvError::StaleCursor { .. }) => {
                    restarts += 1;
                    if restarts > MAX_STALE_CURSOR_RESTARTS {
                        return Err(broker_kv::StaleCursorSnafu.build().into());
                    }
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            if page.rows.is_empty() {
                break;
            }
            let ops: Vec<Mutation> = page
                .rows
                .into_iter()
                .map(|(k, rec)| Mutation::delete(k).when(Condition::Revision(rec.revision)))
                .collect();
            let count = ops.len() as u64;
            match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
                Ok(_) => deleted_total += count,
                Err(KvError::Conflict { .. }) => {
                    // Concurrent purger already deleted some keys; re-scan from `start`.
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
        }

        let del_marker = [
            Mutation::delete(purge_marker_key(self.table, client_id, generation))
                .when(Condition::Revision(marker_rev)),
        ];
        match self
            .write_with_idempotent_retry(Uuid::new_v4(), &del_marker)
            .await
        {
            Ok(_) | Err(KvError::Conflict { .. }) => Ok(deleted_total),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete a terminal `WillDecision` (`b"w" || will_id`) conditioned on its revision.
    pub async fn delete_will_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
        expected_rev: u64,
    ) -> Result<(), BrokerError> {
        Self::validate_client_id(client_id)?;
        let ops = [
            Mutation::delete(will_decision_key(self.table, client_id, will_id))
                .when(Condition::Revision(expected_rev)),
        ];
        match self.write_with_idempotent_retry(Uuid::new_v4(), &ops).await {
            Ok(_) | Err(KvError::Conflict { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broker_kv::{PartitionId, RangePartition};
    use object_store::memory::InMemory;
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};
    use std::time::Duration;

    const TABLE: TableId = TableId(1);

    async fn mem_store() -> Arc<SessionStore> {
        let db = Db::builder("session-store-tests", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let range = RangePartition {
            id: PartitionId(1),
            table: TABLE,
            lower: None,
            upper: None,
        };
        let ps = Arc::new(PartitionStore::from_db(db, range).await.unwrap());
        SessionStore::new(PartitionClient::local(ps), TABLE)
    }

    #[test]
    fn all_nine_codecs_roundtrip_and_reject_corruption() {
        let gen_id = Uuid::new_v4();
        let will_id = Uuid::new_v4();

        // 1. SessionRoot (connected + disconnected + invalid invariants)
        let root_conn = SessionRoot {
            generation: gen_id,
            session_epoch: 7,
            broker_id: 2,
            incarnation_id: 99,
            conn_id: 123,
            connected: true,
            expiry_secs: 60,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will: Some(AttachedWill {
                will_id,
                delay_secs: 10,
                closed_at_ms: None,
                due_at_ms: None,
            }),
        };
        let raw = root_conn.encode().unwrap();
        assert_eq!(SessionRoot::decode(raw.clone()).unwrap(), root_conn);
        // Trailing byte rejected.
        let mut bad = raw.to_vec();
        bad.push(0);
        assert!(SessionRoot::decode(Bytes::from(bad)).is_err());
        // Truncated rejected.
        assert!(SessionRoot::decode(raw.slice(..10)).is_err());

        let mut bad_root = root_conn.clone();
        bad_root.expires_at_ms = Some(1000);
        assert!(bad_root.encode().is_err());

        let root_disc = SessionRoot {
            connected: false,
            disconnected_at_ms: 5000,
            expires_at_ms: Some(65_000),
            active_will: Some(AttachedWill {
                will_id,
                delay_secs: 10,
                closed_at_ms: Some(5000),
                due_at_ms: Some(15_000),
            }),
            ..root_conn
        };
        assert_eq!(
            SessionRoot::decode(root_disc.encode().unwrap()).unwrap(),
            root_disc
        );

        // 2. WillDecision (all 5 variants + mismatched UUID)
        let decisions = [
            WillDecision::Armed {
                generation: gen_id,
                session_epoch: 1,
                delay_secs: 5,
            },
            WillDecision::Waiting {
                generation: gen_id,
                session_epoch: 2,
                delay_secs: 5,
                closed_at_ms: 100,
                due_at_ms: 5100,
            },
            WillDecision::Ready {
                generation: gen_id,
                session_epoch: 2,
                closed_at_ms: 100,
                due_at_ms: 5100,
            },
            WillDecision::Cancelled {
                generation: gen_id,
                session_epoch: 3,
            },
            WillDecision::Aborted {
                aborted_at_ms: 9999,
            },
        ];
        for d in decisions {
            let b = d.encode(will_id).unwrap();
            assert_eq!(WillDecision::decode(b.clone(), will_id).unwrap(), d);
            assert!(WillDecision::decode(b, Uuid::new_v4()).is_err());
        }

        // 3. PurgeMarker
        let pm = PurgeMarker {
            generation: gen_id,
            created_at_ms: 42_000,
        };
        let pmb = pm.encode().unwrap();
        assert_eq!(PurgeMarker::decode(pmb.clone(), gen_id).unwrap(), pm);
        assert!(PurgeMarker::decode(pmb, Uuid::new_v4()).is_err());

        // 4. SubscriptionRecord
        let sub = DurableSub {
            max_qos: 2,
            no_local: true,
            retain_as_published: true,
            retain_handling: 1,
            sub_id: Some(77),
            subscribed_at_ms: 12345,
        };
        assert_eq!(
            decode_subscription(encode_subscription(&sub).unwrap()).unwrap(),
            sub
        );

        // 5 & 6. CursorRecord / FilterFloorRecord
        let cr = CursorRecord {
            ack_offset: 98765,
            updated_at_ms: 54321,
        };
        assert_eq!(CursorRecord::decode(cr.encode()).unwrap(), cr);

        // 7. InflightOutManifest (Inline + Chunked + compact PubrelSent)
        let mut metadata = MqttRecordMetadata {
            qos: 2,
            retain: true,
            publisher_client_id: Some("pub-1".into()),
            content_type: Some("application/json".into()),
            ..Default::default()
        };
        metadata.user_properties.push(("k".into(), "v".into()));
        let m_inline = InflightOutManifest {
            step: InflightStep::PublishSent,
            qos: 2,
            retain: true,
            stream_id: Some(StreamId(7)),
            offset: 42,
            topic: "a/b/c".into(),
            metadata: metadata.clone(),
            sub_ids: vec![1, 2],
            storage: InflightPayloadStorage::Inline(Bytes::from_static(b"hello")),
        };
        assert_eq!(
            InflightOutManifest::decode(m_inline.encode().unwrap()).unwrap(),
            m_inline
        );

        let m_pubrel = InflightOutManifest {
            step: InflightStep::PubrelSent,
            qos: 2,
            retain: false,
            stream_id: Some(StreamId(7)),
            offset: 42,
            topic: String::new(),
            metadata: MqttRecordMetadata::default(),
            sub_ids: vec![],
            storage: InflightPayloadStorage::Inline(Bytes::new()),
        };
        let pubrel_bytes = m_pubrel.encode().unwrap();
        assert!(pubrel_bytes.len() <= 17);
        assert_eq!(InflightOutManifest::decode(pubrel_bytes).unwrap(), m_pubrel);

        // 8. InflightChunkRecord
        let chunk = InflightChunkRecord {
            inflight_nonce: Uuid::new_v4(),
            chunk_bytes: Bytes::from(vec![0xAB; 1024]),
        };
        assert_eq!(
            InflightChunkRecord::decode(chunk.encode().unwrap()).unwrap(),
            chunk
        );

        // 9. Qos2InRecord
        let q2 = InflightIn {
            stream_id: StreamId(3),
            offset: 99,
            session_epoch: 5,
            stage: Qos2Stage::Published,
            retain_intent: Some(RetainedIntent {
                op_id: Uuid::new_v4(),
                timestamp_ms: 888,
                observed_rev: 12,
            }),
        };
        assert_eq!(decode_qos2_in(encode_qos2_in(&q2).unwrap()).unwrap(), q2);
    }

    #[tokio::test]
    async fn wal_frame_preflight_matches_partition_server_exact_boundary() {
        let store = mem_store().await;
        let client_id = "cid-exact-boundary";
        let gen_id = Uuid::new_v4();
        let root = SessionRoot {
            generation: gen_id,
            session_epoch: 1,
            broker_id: 1,
            incarnation_id: 1,
            conn_id: 1,
            connected: true,
            expiry_secs: 60,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will: None,
        };
        let lease_rev = store
            .write_once(
                Uuid::new_v4(),
                &[Mutation::put(
                    root_key(TABLE, client_id),
                    root.encode().unwrap(),
                )],
            )
            .await
            .unwrap();

        let ikey = inflight_out_key(TABLE, client_id, gen_id, 1);
        let probe = [
            Mutation::check(root_key(TABLE, client_id), Condition::Revision(lease_rev)),
            Mutation::put(ikey.clone(), Bytes::new()),
        ];
        let overhead = estimate_batch_wal_bytes(&probe).unwrap();
        let exact_val = Bytes::from(vec![b'x'; MAX_WAL_FRAME_BYTES - overhead]);
        let ok_ops = [
            Mutation::check(root_key(TABLE, client_id), Condition::Revision(lease_rev)),
            Mutation::put(ikey.clone(), exact_val),
        ];
        assert_eq!(
            estimate_batch_wal_bytes(&ok_ops).unwrap(),
            MAX_WAL_FRAME_BYTES
        );
        store.write_once(Uuid::new_v4(), &ok_ops).await.unwrap();

        // +1 byte fails preflight before reaching SlateDB!
        let over_ops = [
            Mutation::check(root_key(TABLE, client_id), Condition::Revision(lease_rev)),
            Mutation::put(
                ikey,
                Bytes::from(vec![b'x'; MAX_WAL_FRAME_BYTES - overhead + 1]),
            ),
        ];
        assert!(matches!(
            preflight_batch(&over_ops),
            Err(BrokerError::MessageTooLarge {
                actual_bytes,
                max_bytes,
                ..
            })
                if actual_bytes == MAX_WAL_FRAME_BYTES + 1 && max_bytes == MAX_WAL_FRAME_BYTES
        ));
    }

    #[tokio::test]
    async fn chunked_inflight_monotonic_cursors_qos2_and_generation_purge_e2e() {
        let store = mem_store().await;
        let client_id = "cid-e2e";
        let gen1 = Uuid::new_v4();
        let root1 = SessionRoot {
            generation: gen1,
            session_epoch: 1,
            broker_id: 1,
            incarnation_id: 10,
            conn_id: 1,
            connected: true,
            expiry_secs: 60,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will: None,
        };
        let rev1 = store
            .write_once(
                Uuid::new_v4(),
                &[Mutation::put(
                    root_key(TABLE, client_id),
                    root1.encode().unwrap(),
                )],
            )
            .await
            .unwrap();

        // 1. Subscriptions + monotonic cursors + filter floors.
        let sub = DurableSub {
            max_qos: 2,
            no_local: false,
            retain_as_published: true,
            retain_handling: 0,
            sub_id: Some(9),
            subscribed_at_ms: 100,
        };
        assert!(
            store
                .persist_subscribe_batch(
                    client_id,
                    gen1,
                    rev1,
                    &[("sensors/#".into(), sub)],
                    &[(StreamId(7), 50)],
                    &[("sensors/#".into(), StreamId(7), 50)],
                    100,
                )
                .await
                .unwrap()
        );
        // Reordered lower cursor update must NOT rewind!
        assert!(
            store
                .upsert_cursors_monotonic(client_id, gen1, rev1, &[(StreamId(7), 20)], 110)
                .await
                .unwrap()
        );
        assert_eq!(
            store.list_cursors(client_id, gen1).await.unwrap()[&StreamId(7)],
            50
        );
        assert!(
            store
                .upsert_cursors_monotonic(client_id, gen1, rev1, &[(StreamId(7), 88)], 120)
                .await
                .unwrap()
        );
        assert_eq!(
            store.list_cursors(client_id, gen1).await.unwrap()[&StreamId(7)],
            88
        );
        assert_eq!(
            store
                .get_filter_floor(client_id, gen1, "sensors/#", StreamId(7))
                .await
                .unwrap(),
            Some(50)
        );

        // 2. Large 2.5 MiB outbound InflightOut -> chunked K rows -> exact reassembly -> PubrelSent strips chunks!
        let big_payload = Bytes::from(vec![0x5Au8; 2 * 1024 * 1024 + 500_000]);
        let inflight = InflightOut {
            step: InflightStep::PublishSent,
            qos: 2,
            retain: false,
            stream_id: Some(StreamId(7)),
            offset: 88,
            topic: "sensors/big".into(),
            metadata: MqttRecordMetadata {
                qos: 2,
                ..Default::default()
            },
            sub_ids: vec![9],
            payload: big_payload.clone(),
        };
        let (ok, chunks) = store
            .upsert_inflight_out(client_id, gen1, rev1, 11, &inflight)
            .await
            .unwrap();
        assert!(ok);
        assert_eq!(chunks, 5);
        let listed = store.list_inflight_out(client_id, gen1).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].0, 11);
        assert_eq!(listed[0].1.payload, big_payload);

        // PubrelSent compacts I and deletes all 5 K chunks.
        let mut pubrel = inflight.clone();
        pubrel.step = InflightStep::PubrelSent;
        let (ok, _) = store
            .upsert_inflight_out(client_id, gen1, rev1, 11, &pubrel)
            .await
            .unwrap();
        assert!(ok);
        let (k_start, k_end) = inflight_chunk_row_range(gen1, 11);
        assert!(
            store
                .scan_row_range_all(client_id, k_start, k_end, PageLimit::default())
                .await
                .unwrap()
                .is_empty()
        );

        // 3. Inbound QoS 2 3-stage lifecycle & stale-lease rejection.
        assert_eq!(
            store
                .reserve_qos2_in(client_id, gen1, rev1, 1, 77)
                .await
                .unwrap(),
            Qos2ReserveOutcome::Reserved
        );
        assert!(matches!(
            store
                .reserve_qos2_in(client_id, gen1, rev1, 1, 77)
                .await
                .unwrap(),
            Qos2ReserveOutcome::AlreadyExists(m) if m.stage == Qos2Stage::Reserved
        ));
        assert!(
            store
                .commit_qos2_in(
                    client_id,
                    gen1,
                    rev1,
                    1,
                    77,
                    StreamId(7),
                    90,
                    Qos2Stage::Completed,
                    None
                )
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .delete_qos2_in(client_id, gen1, rev1, 77)
                .await
                .unwrap(),
            Qos2DeleteOutcome::Deleted
        );
        assert_eq!(
            store
                .delete_qos2_in(client_id, gen1, rev1, 77)
                .await
                .unwrap(),
            Qos2DeleteOutcome::NotFound
        );

        // 4. Clean Start cutover to gen2 + PurgeMarker(gen1) -> stale rev1 rejected, purge drains to 0!
        let gen2 = Uuid::new_v4();
        let root2 = SessionRoot {
            generation: gen2,
            session_epoch: 2,
            ..root1
        };
        let marker = PurgeMarker {
            generation: gen1,
            created_at_ms: 200,
        };
        let rev2 = store
            .write_once(
                Uuid::new_v4(),
                &[
                    Mutation::put(root_key(TABLE, client_id), root2.encode().unwrap())
                        .when(Condition::Revision(rev1)),
                    Mutation::put(
                        purge_marker_key(TABLE, client_id, gen1),
                        marker.encode().unwrap(),
                    )
                    .when(Condition::Absent),
                ],
            )
            .await
            .unwrap();
        assert!(rev2 > rev1);
        // Stale rev1 rejected immediately by Check(b"s", Revision(rev1))!
        assert_eq!(
            store
                .reserve_qos2_in(client_id, gen1, rev1, 1, 88)
                .await
                .unwrap(),
            Qos2ReserveOutcome::EpochMismatch
        );
        assert_eq!(
            store
                .delete_qos2_in(client_id, gen1, rev1, 77)
                .await
                .unwrap(),
            Qos2DeleteOutcome::EpochMismatch
        );
        // New generation sees 0 old rows immediately (O(1) Clean Start).
        assert!(
            store
                .list_subscriptions(client_id, gen2)
                .await
                .unwrap()
                .is_empty()
        );

        // Bounded purge drains every gen1 row and deletes PurgeMarker.
        let purged = store.purge_generation(client_id, gen1).await.unwrap();
        assert_eq!(purged, 4); // 1 sub + 1 cursor + 1 filter_floor + 1 inflight
        assert!(
            store
                .get_purge_marker(client_id, gen1)
                .await
                .unwrap()
                .is_none()
        );
        let (g1_start, g1_end) = gen_row_range(gen1);
        assert!(
            store
                .scan_row_range_all(client_id, g1_start, g1_end, PageLimit::default())
                .await
                .unwrap()
                .is_empty()
        );
    }
}

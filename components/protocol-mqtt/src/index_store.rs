//! Partition KV stores for M6b (`NS_SHARE_CURSOR = 5`) and M6c (`NS_INDEX = 6`),
//! eliminating all direct MySQL / `sqlx` dependencies from `protocol-mqtt`.
//!
//! ## Namespace 5 — `NS_SHARE_CURSOR` (M6b)
//! - `PartitionKey`: `share_group_len:u16_be || share_group_utf8 || topic_filter_utf8`
//! - `RowKey`: `b"c" || stream_id:u32_be`
//! - `Value`: `CursorRecord` (`v1 || ack_offset:u64_be || updated_at_ms:u64_be`)
//!
//! ## Namespace 6 — `NS_INDEX` (M6c Discovery & Wake Queues)
//! All entries are lightweight, revision-fenced, self-healing pointers over `NS_SESSION`:
//! - `b"C" || client_id` / `b"p"`: per-ClientID monotonic `kv_revision` index pointer
//! - `b"O" || broker_ord:u32_be || inc:u64_be || client_id` / `b"s"` or `b"w"||will_id`: owner index
//! - `b"E" || expires_at_ms:u64_be || client_id` / `b"e"`: session expiry queue
//! - `b"W" || will_id[16]` / `b"w"`: primary `WillWork` record
//! - `b"T" || state:u8 || next_wake_ms:u64_be || will_id[16]` / `b"i"`: Will wake queue
//! - `b"G" || cid_len:u16_be || client_id || gen[16]` / `b"g"`: primary `PurgeWork` record
//! - `b"P" || next_wake_ms:u64_be || cid_len:u16_be || client_id || gen[16]` / `b"p"`: purge wake queue

use std::collections::HashSet;
use std::sync::Arc;

use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use broker_kv::{
    Condition, Error as KvError, Key, Mutation, PageLimit, PartitionClient, Query, Scan, TableId,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use common::types::StreamId;
use uuid::Uuid;

use crate::session_store::{CursorRecord, SessionRoot, WillDecision};
use crate::store::{MAX_CLIENT_ID_BYTES, MAX_SHARE_GROUP_BYTES, MAX_TOPIC_BYTES, SessionLease};
use crate::will_work::{PurgeWork, STAGING_TIMEOUT_MS, WillWork, WillWorkPage, WorkState};

/// Namespace for shared-subscription cursors (`$share/{group}/{filter}`, M6b).
pub const NS_SHARE_CURSOR: u16 = 5;
/// Namespace for KV secondary discovery & wake indexes (M6c).
pub const NS_INDEX: u16 = 6;

const CODEC_VERSION: u8 = 1;
const MAX_CAS_RETRIES: usize = 8;
const MAX_STALE_CURSOR_RESTARTS: usize = 16;

const TAG_CLIENT_PTR: u8 = b'C';
const TAG_EXPIRY: u8 = b'E';
const TAG_PURGE_PRIMARY: u8 = b'G';
const TAG_OWNER: u8 = b'O';
const TAG_PURGE_WAKE: u8 = b'P';
const TAG_WILL_WAKE: u8 = b'T';
const TAG_WILL_PRIMARY: u8 = b'W';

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

/// Flip the sign bit so `i32` values sort in exact numerical order as big-endian `u32`.
#[inline]
fn encode_i32_ordered(v: i32) -> u32 {
    (v as u32) ^ 0x8000_0000
}

#[inline]
fn decode_i32_ordered(v: u32) -> i32 {
    (v ^ 0x8000_0000) as i32
}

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

fn take_opt_i32(src: &mut Bytes) -> Option<Option<i32>> {
    match src.try_get_u8().ok()? {
        0 => Some(None),
        1 => Some(Some(src.try_get_i32().ok()?)),
        _ => None,
    }
}

fn take_opt_uuid(src: &mut Bytes) -> Option<Option<Uuid>> {
    match src.try_get_u8().ok()? {
        0 => Some(None),
        1 => Some(Some(take_uuid(src)?)),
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

fn put_opt_i32(buf: &mut BytesMut, val: Option<i32>) {
    match val {
        None => buf.put_u8(0),
        Some(v) => {
            buf.put_u8(1);
            buf.put_i32(v);
        }
    }
}

fn put_opt_uuid(buf: &mut BytesMut, val: Option<Uuid>) {
    match val {
        None => buf.put_u8(0),
        Some(id) => {
            buf.put_u8(1);
            buf.put_slice(id.as_bytes());
        }
    }
}

// -----------------------------------------------------------------------------
// Key builders
// -----------------------------------------------------------------------------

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

fn client_ptr_key(table: TableId, client_id: &str) -> Key {
    let mut pk = BytesMut::with_capacity(1 + client_id.len());
    pk.put_u8(TAG_CLIENT_PTR);
    pk.put_slice(client_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"p"))
}

fn owner_session_key(table: TableId, broker_id: i32, incarnation_id: u64, client_id: &str) -> Key {
    let mut pk = BytesMut::with_capacity(13 + client_id.len());
    pk.put_u8(TAG_OWNER);
    pk.put_u32(encode_i32_ordered(broker_id));
    pk.put_u64(incarnation_id);
    pk.put_slice(client_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"s"))
}

fn owner_staging_will_key(
    table: TableId,
    broker_id: i32,
    incarnation_id: u64,
    client_id: &str,
    will_id: Uuid,
) -> Key {
    let mut pk = BytesMut::with_capacity(13 + client_id.len());
    pk.put_u8(TAG_OWNER);
    pk.put_u32(encode_i32_ordered(broker_id));
    pk.put_u64(incarnation_id);
    pk.put_slice(client_id.as_bytes());
    let mut row = BytesMut::with_capacity(17);
    row.put_u8(b'w');
    row.put_slice(will_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), row.freeze())
}

fn expiry_key(table: TableId, expires_at_ms: u64, client_id: &str) -> Key {
    let mut pk = BytesMut::with_capacity(9 + client_id.len());
    pk.put_u8(TAG_EXPIRY);
    pk.put_u64(expires_at_ms);
    pk.put_slice(client_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"e"))
}

fn will_primary_key(table: TableId, will_id: Uuid) -> Key {
    let mut pk = BytesMut::with_capacity(17);
    pk.put_u8(TAG_WILL_PRIMARY);
    pk.put_slice(will_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"w"))
}

fn will_wake_key(table: TableId, state: WorkState, next_wake_ms: u64, will_id: Uuid) -> Key {
    let mut pk = BytesMut::with_capacity(26);
    pk.put_u8(TAG_WILL_WAKE);
    pk.put_u8(state as u8);
    pk.put_u64(next_wake_ms);
    pk.put_slice(will_id.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"i"))
}

fn purge_primary_key(table: TableId, client_id: &str, generation: Uuid) -> Key {
    let mut pk = BytesMut::with_capacity(19 + client_id.len());
    pk.put_u8(TAG_PURGE_PRIMARY);
    pk.put_u16(client_id.len() as u16);
    pk.put_slice(client_id.as_bytes());
    pk.put_slice(generation.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"g"))
}

fn purge_wake_key(table: TableId, next_wake_ms: u64, client_id: &str, generation: Uuid) -> Key {
    let mut pk = BytesMut::with_capacity(27 + client_id.len());
    pk.put_u8(TAG_PURGE_WAKE);
    pk.put_u64(next_wake_ms);
    pk.put_u16(client_id.len() as u16);
    pk.put_slice(client_id.as_bytes());
    pk.put_slice(generation.as_bytes());
    Key::new(table, NS_INDEX, pk.freeze(), Bytes::from_static(b"p"))
}

// -----------------------------------------------------------------------------
// Value codecs
// -----------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
struct ClientIndexPointer {
    kv_revision: u64,
    connected: bool,
    broker_id: i32,
    incarnation_id: u64,
    expires_at_ms: Option<u64>,
}

impl ClientIndexPointer {
    fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(32);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.kv_revision);
        buf.put_u8(u8::from(self.connected));
        buf.put_i32(self.broker_id);
        buf.put_u64(self.incarnation_id);
        put_opt_u64(&mut buf, self.expires_at_ms);
        buf.freeze()
    }

    fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let kv_revision = src.try_get_u64().ok()?;
            let connected = match src.try_get_u8().ok()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            let broker_id = src.try_get_i32().ok()?;
            let incarnation_id = src.try_get_u64().ok()?;
            let expires_at_ms = take_opt_u64(&mut src)?;
            src.is_empty().then_some(Self {
                kv_revision,
                connected,
                broker_id,
                incarnation_id,
                expires_at_ms,
            })
        };
        inner().ok_or_else(|| corrupt("malformed ClientIndexPointer"))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionIndexValue {
    kv_revision: u64,
    generation: Uuid,
    session_epoch: u64,
    broker_id: i32,
    incarnation_id: u64,
    conn_id: u64,
    connected: bool,
    expires_at_ms: Option<u64>,
    active_will_id: Option<Uuid>,
}

impl SessionIndexValue {
    fn from_root(root: &SessionRoot, kv_revision: u64) -> Self {
        Self {
            kv_revision,
            generation: root.generation,
            session_epoch: root.session_epoch,
            broker_id: root.broker_id,
            incarnation_id: root.incarnation_id,
            conn_id: root.conn_id,
            connected: root.connected,
            expires_at_ms: root.expires_at_ms,
            active_will_id: root.active_will.map(|w| w.will_id),
        }
    }

    fn into_lease(self) -> SessionLease {
        SessionLease {
            generation: self.generation,
            root_revision: self.kv_revision,
            session_epoch: self.session_epoch,
            broker_id: self.broker_id,
            incarnation_id: self.incarnation_id,
            conn_id: self.conn_id,
            connected: self.connected,
            expiry_secs: 0,
            disconnected_at_ms: 0,
            expires_at_ms: self.expires_at_ms,
            active_will_id: self.active_will_id,
        }
    }

    fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(80);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.kv_revision);
        buf.put_slice(self.generation.as_bytes());
        buf.put_u64(self.session_epoch);
        buf.put_i32(self.broker_id);
        buf.put_u64(self.incarnation_id);
        buf.put_u64(self.conn_id);
        buf.put_u8(u8::from(self.connected));
        put_opt_u64(&mut buf, self.expires_at_ms);
        put_opt_uuid(&mut buf, self.active_will_id);
        buf.freeze()
    }

    fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let kv_revision = src.try_get_u64().ok()?;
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
            let expires_at_ms = take_opt_u64(&mut src)?;
            let active_will_id = take_opt_uuid(&mut src)?;
            src.is_empty().then_some(Self {
                kv_revision,
                generation,
                session_epoch,
                broker_id,
                incarnation_id,
                conn_id,
                connected,
                expires_at_ms,
                active_will_id,
            })
        };
        inner().ok_or_else(|| corrupt("malformed SessionIndexValue"))
    }
}

pub fn encode_will_work(w: &WillWork) -> Result<Bytes, BrokerError> {
    check_size(w.client_id.len(), MAX_CLIENT_ID_BYTES)?;
    if w.will_id.is_nil() || w.client_id.is_empty() || w.work_version == 0 {
        return Err(corrupt("invalid WillWork"));
    }
    let mut buf = BytesMut::with_capacity(128 + w.client_id.len());
    buf.put_u8(CODEC_VERSION);
    buf.put_slice(w.will_id.as_bytes());
    buf.put_u16(w.client_id.len() as u16);
    buf.put_slice(w.client_id.as_bytes());
    put_opt_u64(&mut buf, w.session_epoch);
    buf.put_u8(w.state as u8);
    buf.put_u32(w.delay_secs);
    buf.put_u64(w.created_at_ms);
    put_opt_u64(&mut buf, w.closed_at_ms);
    put_opt_u64(&mut buf, w.due_at_ms);
    put_opt_u64(&mut buf, w.next_wake_ms);
    buf.put_u32(w.retry_count);
    buf.put_u64(w.work_version);
    buf.put_u64(w.kv_revision);
    put_opt_i32(&mut buf, w.owner_broker_id);
    put_opt_u64(&mut buf, w.owner_incarnation_id);
    Ok(buf.freeze())
}

pub fn decode_will_work(mut src: Bytes) -> Result<WillWork, BrokerError> {
    let mut inner = || -> Option<WillWork> {
        if src.try_get_u8().ok()? != CODEC_VERSION {
            return None;
        }
        let will_id = take_uuid(&mut src)?;
        let cid_len = src.try_get_u16().ok()? as usize;
        let client_id = std::str::from_utf8(src.get(..cid_len)?).ok()?.to_owned();
        src.advance(cid_len);
        let session_epoch = take_opt_u64(&mut src)?;
        let state = match src.try_get_u8().ok()? {
            0 => WorkState::Staging,
            1 => WorkState::Armed,
            2 => WorkState::Waiting,
            3 => WorkState::Ready,
            4 => WorkState::Cleanup,
            _ => return None,
        };
        let delay_secs = src.try_get_u32().ok()?;
        let created_at_ms = src.try_get_u64().ok()?;
        let closed_at_ms = take_opt_u64(&mut src)?;
        let due_at_ms = take_opt_u64(&mut src)?;
        let next_wake_ms = take_opt_u64(&mut src)?;
        let retry_count = src.try_get_u32().ok()?;
        let work_version = src.try_get_u64().ok()?;
        let kv_revision = src.try_get_u64().ok()?;
        let owner_broker_id = take_opt_i32(&mut src)?;
        let owner_incarnation_id = take_opt_u64(&mut src)?;
        if !src.is_empty()
            || client_id.is_empty()
            || work_version == 0
            || (next_wake_ms.is_none() != (state == WorkState::Armed))
            || (state == WorkState::Staging && session_epoch.is_some())
            || (matches!(
                state,
                WorkState::Armed | WorkState::Waiting | WorkState::Ready
            ) && session_epoch.is_none())
            || (matches!(state, WorkState::Waiting | WorkState::Ready)
                && (closed_at_ms.is_none() || due_at_ms.is_none()))
        {
            return None;
        }
        Some(WillWork {
            will_id,
            client_id,
            session_epoch,
            state,
            delay_secs,
            created_at_ms,
            closed_at_ms,
            due_at_ms,
            next_wake_ms,
            retry_count,
            work_version,
            kv_revision,
            owner_broker_id,
            owner_incarnation_id,
        })
    };
    inner().ok_or_else(|| corrupt("malformed WillWork KV record"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PurgeRecord {
    created_at_ms: u64,
    next_wake_ms: u64,
    retry_count: u32,
}

impl PurgeRecord {
    fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(21);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.created_at_ms);
        buf.put_u64(self.next_wake_ms);
        buf.put_u32(self.retry_count);
        buf.freeze()
    }

    fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
        let mut inner = || -> Option<Self> {
            if src.try_get_u8().ok()? != CODEC_VERSION {
                return None;
            }
            let created_at_ms = src.try_get_u64().ok()?;
            let next_wake_ms = src.try_get_u64().ok()?;
            let retry_count = src.try_get_u32().ok()?;
            src.is_empty().then_some(Self {
                created_at_ms,
                next_wake_ms,
                retry_count,
            })
        };
        inner().ok_or_else(|| corrupt("malformed PurgeRecord KV record"))
    }
}

// -----------------------------------------------------------------------------
// IndexStore (`NS_SHARE_CURSOR = 5` & `NS_INDEX = 6`)
// -----------------------------------------------------------------------------

#[derive(Clone)]
pub struct IndexStore {
    kv: Option<PartitionClient>,
    table: TableId,
}

impl IndexStore {
    pub fn new(kv: PartitionClient, table: TableId) -> Arc<Self> {
        Arc::new(Self {
            kv: Some(kv),
            table,
        })
    }

    pub fn disabled(table: TableId) -> Arc<Self> {
        Arc::new(Self { kv: None, table })
    }

    pub fn table(&self) -> TableId {
        self.table
    }

    pub fn is_enabled(&self) -> bool {
        self.kv.is_some()
    }

    fn client(&self) -> Result<&PartitionClient, BrokerError> {
        self.kv.as_ref().ok_or_else(|| {
            InvalidConfigSnafu {
                message: "redirect-only MQTT listener has no index KV client",
            }
            .build()
        })
    }

    async fn put_best_effort(&self, key: Key, val: Bytes) {
        if let Ok(kv) = self.client() {
            let _ = kv.put(Uuid::new_v4(), key, val).await;
        }
    }

    async fn delete_best_effort(&self, key: Key) {
        if let Ok(kv) = self.client() {
            let _ = kv.delete(Uuid::new_v4(), key).await;
        }
    }

    // -------------------------------------------------------------------------
    // M6b: Shared-subscription cursors (`NS_SHARE_CURSOR = 5`)
    // -------------------------------------------------------------------------

    pub async fn get_share_cursor(
        &self,
        share_group: &str,
        topic_filter: &str,
        stream_id: StreamId,
    ) -> Result<Option<u64>, BrokerError> {
        let key = share_cursor_key(self.table, share_group, topic_filter, stream_id)?;
        let Some(rec) = self.client()?.get(&key).await? else {
            return Ok(None);
        };
        Ok(Some(CursorRecord::decode(rec.value)?.ack_offset))
    }

    /// Monotonically advance `(share_group, topic_filter, stream_id)` in `NS_SHARE_CURSOR = 5`
    /// using per-group revision CAS (`GREATEST` across concurrent `$share` members).
    pub async fn upsert_share_cursor_monotonic(
        &self,
        share_group: &str,
        topic_filter: &str,
        stream_id: StreamId,
        ack_offset: u64,
        updated_at_ms: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let key = share_cursor_key(self.table, share_group, topic_filter, stream_id)?;
        for attempt in 0..MAX_CAS_RETRIES {
            let cond = match kv.get(&key).await? {
                Some(rec) => {
                    let parsed = CursorRecord::decode(rec.value)?;
                    if ack_offset <= parsed.ack_offset {
                        return Ok(());
                    }
                    Condition::Revision(rec.revision)
                }
                None => Condition::Absent,
            };
            let val = CursorRecord {
                ack_offset,
                updated_at_ms,
            }
            .encode();
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(key.clone(), val).when(cond)],
                )
                .await
            {
                Ok(_) => return Ok(()),
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(corrupt("share cursor CAS contention exhausted"))
    }

    // -------------------------------------------------------------------------
    // M6c: Session Owner & Expiry Indexes (`b"C"`, `b"O"`, `b"E"`)
    // -------------------------------------------------------------------------

    /// Monotonically project `SessionRoot` at `kv_revision` into `NS_INDEX` (`b"C"` + `b"O"`/`b"E"`).
    /// Returns `Ok(true)` if `kv_revision` is current (advanced or already at this exact revision),
    /// and `Ok(false)` only if a strictly newer `kv_revision` already superseded it.
    pub async fn sync_session_index(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
    ) -> Result<bool, BrokerError> {
        self.sync_session_index_with_hint(client_id, root, kv_revision, false)
            .await
    }

    /// Like [`Self::sync_session_index`], skipping the initial `get(b"C")` round-trip when
    /// `expect_absent` is `true` (e.g. first `CONNECT` for a brand-new `ClientID`, falling back
    /// to read-modify-CAS on `Conflict`).
    pub async fn sync_session_index_with_hint(
        &self,
        client_id: &str,
        root: &SessionRoot,
        kv_revision: u64,
        expect_absent: bool,
    ) -> Result<bool, BrokerError> {
        let kv = self.client()?;
        let ckey = client_ptr_key(self.table, client_id);
        let new_ptr = ClientIndexPointer {
            kv_revision,
            connected: root.connected,
            broker_id: root.broker_id,
            incarnation_id: root.incarnation_id,
            expires_at_ms: root.expires_at_ms,
        };
        let mut old_ptr: Option<ClientIndexPointer> = None;
        for attempt in 0..MAX_CAS_RETRIES {
            let cond = if attempt == 0 && expect_absent {
                old_ptr = None;
                Condition::Absent
            } else {
                match kv.get(&ckey).await? {
                    Some(rec) => {
                        let existing = ClientIndexPointer::decode(rec.value)?;
                        if existing.kv_revision > kv_revision {
                            return Ok(false);
                        }
                        if existing.kv_revision == kv_revision {
                            // Exact same revision was already projected (e.g. by a concurrent
                            // evicted broker's `reconcile_session_index_from_kv`); keep `old_ptr`
                            // as `None` and still idempotently ensure the active secondary pointer
                            // exists before returning `Ok(true)`.
                            old_ptr = None;
                            break;
                        }
                        old_ptr = Some(existing);
                        Condition::Revision(rec.revision)
                    }
                    None => {
                        old_ptr = None;
                        Condition::Absent
                    }
                }
            };
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(ckey.clone(), new_ptr.encode()).when(cond)],
                )
                .await
            {
                Ok(_) => break,
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }

        // Remove superseded owner/expiry pointer if it moved.
        if let Some(old) = old_ptr {
            if old.connected
                && (!root.connected
                    || old.broker_id != root.broker_id
                    || old.incarnation_id != root.incarnation_id)
            {
                self.delete_best_effort(owner_session_key(
                    self.table,
                    old.broker_id,
                    old.incarnation_id,
                    client_id,
                ))
                .await;
            }
            if !old.connected
                && let Some(old_exp) = old.expires_at_ms
                && (root.connected || root.expires_at_ms != Some(old_exp))
            {
                self.delete_best_effort(expiry_key(self.table, old_exp, client_id))
                    .await;
            }
        }

        // Install the active secondary pointer.
        let val = SessionIndexValue::from_root(root, kv_revision).encode();
        if root.connected {
            kv.put(
                Uuid::new_v4(),
                owner_session_key(self.table, root.broker_id, root.incarnation_id, client_id),
                val,
            )
            .await?;
        } else if let Some(exp) = root.expires_at_ms {
            kv.put(Uuid::new_v4(), expiry_key(self.table, exp, client_id), val)
                .await?;
        }
        Ok(true)
    }

    pub async fn delete_session_index_up_to(
        &self,
        client_id: &str,
        kv_revision: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let ckey = client_ptr_key(self.table, client_id);
        for attempt in 0..MAX_CAS_RETRIES {
            let Some(rec) = kv.get(&ckey).await? else {
                return Ok(());
            };
            let existing = ClientIndexPointer::decode(rec.value)?;
            if existing.kv_revision > kv_revision {
                return Ok(());
            }
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::delete(ckey.clone()).when(Condition::Revision(rec.revision))],
                )
                .await
            {
                Ok(_) => {
                    if existing.connected {
                        self.delete_best_effort(owner_session_key(
                            self.table,
                            existing.broker_id,
                            existing.incarnation_id,
                            client_id,
                        ))
                        .await;
                    } else if let Some(exp) = existing.expires_at_ms {
                        self.delete_best_effort(expiry_key(self.table, exp, client_id))
                            .await;
                    }
                    return Ok(());
                }
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    pub async fn delete_owner_session_pointer(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        client_id: &str,
    ) {
        self.delete_best_effort(owner_session_key(
            self.table,
            broker_id,
            incarnation_id,
            client_id,
        ))
        .await;
    }

    pub async fn delete_expiry_pointer(&self, expires_at_ms: u64, client_id: &str) {
        self.delete_best_effort(expiry_key(self.table, expires_at_ms, client_id))
            .await;
    }

    /// O(due) sorted scan over `b"E" || expires_at_ms || client_id`.
    pub async fn list_expired_sessions(
        &self,
        now_ms: u64,
        after: Option<(u64, &str)>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let kv = self.client()?;
        let mut start = BytesMut::with_capacity(32);
        start.put_u8(TAG_EXPIRY);
        if let Some((exp, cid)) = after {
            start.put_u64(exp);
            start.put_slice(cid.as_bytes());
            start.put_u8(0);
        }
        let end = if now_ms == u64::MAX {
            Bytes::from(vec![TAG_EXPIRY + 1])
        } else {
            let mut b = BytesMut::with_capacity(9);
            b.put_u8(TAG_EXPIRY);
            b.put_u64(now_ms + 1);
            b.freeze()
        };
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, rec) in rows {
            if key.partition.key.len() <= 9 || key.partition.key[0] != TAG_EXPIRY {
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&key.partition.key[9..]) else {
                continue;
            };
            if let Ok(val) = SessionIndexValue::decode(rec.value) {
                out.push((client_id.to_owned(), val.into_lease()));
            }
        }
        Ok(out)
    }

    /// O(distinct owners) discovery of connected `(broker_id, incarnation_id)` pairs by jumping
    /// past each owner's contiguous prefix in `b"O"`.
    pub async fn list_connected_owners(
        &self,
        after: Option<(i32, u64)>,
        limit: u32,
    ) -> Result<Vec<(i32, u64)>, BrokerError> {
        let kv = self.client()?;
        let end = Bytes::from(vec![TAG_OWNER + 1]);
        let mut cur_start = match after {
            Some((b, inc)) => next_owner_prefix(b, inc),
            None => Bytes::from(vec![TAG_OWNER]),
        };
        let mut owners = Vec::new();
        while owners.len() < limit as usize && cur_start < end {
            let page = self
                .scan_range_bounded(kv, cur_start.clone(), end.clone(), 1)
                .await?;
            let Some((key, _)) = page.into_iter().next() else {
                break;
            };
            if key.partition.key.len() < 13 || key.partition.key[0] != TAG_OWNER {
                break;
            }
            let b_ord = u32::from_be_bytes(key.partition.key[1..5].try_into().unwrap());
            let inc = u64::from_be_bytes(key.partition.key[5..13].try_into().unwrap());
            let broker_id = decode_i32_ordered(b_ord);
            owners.push((broker_id, inc));
            cur_start = next_owner_prefix(broker_id, inc);
        }
        Ok(owners)
    }

    pub async fn list_connected_sessions_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<(String, SessionLease)>, BrokerError> {
        let kv = self.client()?;
        let mut start = BytesMut::with_capacity(14 + after.map_or(0, str::len));
        start.put_u8(TAG_OWNER);
        start.put_u32(encode_i32_ordered(broker_id));
        start.put_u64(incarnation_id);
        if let Some(cid) = after {
            start.put_slice(cid.as_bytes());
            start.put_u8(0);
        }
        let end = next_owner_prefix(broker_id, incarnation_id);
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, (limit as usize).saturating_mul(2))
            .await?;
        let mut out = Vec::new();
        for (key, rec) in rows {
            if out.len() >= limit as usize {
                break;
            }
            if key.row.as_ref() != b"s" || key.partition.key.len() <= 13 {
                continue;
            }
            let Ok(client_id) = std::str::from_utf8(&key.partition.key[13..]) else {
                continue;
            };
            if let Ok(val) = SessionIndexValue::decode(rec.value) {
                out.push((client_id.to_owned(), val.into_lease()));
            }
        }
        Ok(out)
    }

    pub async fn list_staging_wills_by_owner(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        limit: u32,
    ) -> Result<Vec<WillWork>, BrokerError> {
        let kv = self.client()?;
        let mut start = BytesMut::with_capacity(13);
        start.put_u8(TAG_OWNER);
        start.put_u32(encode_i32_ordered(broker_id));
        start.put_u64(incarnation_id);
        let end = next_owner_prefix(broker_id, incarnation_id);
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, (limit as usize).saturating_mul(2))
            .await?;
        let mut ids = Vec::new();
        let mut stale_keys = Vec::new();
        for (key, _) in rows {
            if ids.len() >= limit as usize {
                break;
            }
            if key.row.len() == 17
                && key.row[0] == b'w'
                && let Ok(will_id) = Uuid::from_slice(&key.row[1..17])
            {
                ids.push((key, will_id));
            }
        }
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let pkeys: Vec<Key> = ids
            .iter()
            .map(|(_, id)| will_primary_key(self.table, *id))
            .collect();
        let loaded = kv.multi_get(&pkeys).await?;
        let mut out = Vec::with_capacity(ids.len());
        for ((okey, _), rec_opt) in ids.into_iter().zip(loaded) {
            match rec_opt {
                Some(rec) => match decode_will_work(rec.value) {
                    Ok(w) if w.state == WorkState::Staging => out.push(w),
                    _ => stale_keys.push(okey),
                },
                None => stale_keys.push(okey),
            }
        }
        for sk in stale_keys {
            self.delete_best_effort(sk).await;
        }
        Ok(out)
    }

    // -------------------------------------------------------------------------
    // M6c: Will Work & Wake Queue (`b"W"`, `b"T"`, `b"O"/w`)
    // -------------------------------------------------------------------------

    pub async fn reserve_will(
        &self,
        client_id: &str,
        will_id: Uuid,
        delay_secs: u32,
        now_ms: u64,
        owner_broker_id: Option<i32>,
        owner_incarnation_id: Option<u64>,
    ) -> Result<(), BrokerError> {
        if will_id.is_nil() || client_id.is_empty() || client_id.len() > MAX_CLIENT_ID_BYTES {
            return InternalSnafu {
                message: "invalid MQTT Will reservation",
            }
            .fail();
        }
        let kv = self.client()?;
        let wake = now_ms.saturating_add(STAGING_TIMEOUT_MS);
        let work = WillWork {
            will_id,
            client_id: client_id.to_owned(),
            session_epoch: None,
            state: WorkState::Staging,
            delay_secs,
            created_at_ms: now_ms,
            closed_at_ms: None,
            due_at_ms: None,
            next_wake_ms: Some(wake),
            retry_count: 0,
            work_version: 1,
            kv_revision: 0,
            owner_broker_id,
            owner_incarnation_id,
        };
        let pkey = will_primary_key(self.table, will_id);
        kv.write_batch(
            Uuid::new_v4(),
            &[Mutation::put(pkey, encode_will_work(&work)?).when(Condition::Absent)],
        )
        .await?;
        let wake_fut = kv.put(
            Uuid::new_v4(),
            will_wake_key(self.table, WorkState::Staging, wake, will_id),
            Bytes::new(),
        );
        if let (Some(b), Some(inc)) = (owner_broker_id, owner_incarnation_id) {
            let owner_fut = kv.put(
                Uuid::new_v4(),
                owner_staging_will_key(self.table, b, inc, client_id, will_id),
                Bytes::new(),
            );
            tokio::try_join!(wake_fut, owner_fut)?;
        } else {
            wake_fut.await?;
        }
        Ok(())
    }

    pub async fn load_will_work(&self, will_id: Uuid) -> Result<Option<WillWork>, BrokerError> {
        let Some(rec) = self
            .client()?
            .get(&will_primary_key(self.table, will_id))
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(decode_will_work(rec.value)?))
    }

    pub async fn existing_will_ids(&self, ids: &[Uuid]) -> Result<HashSet<Uuid>, BrokerError> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let kv = self.client()?;
        let mut present = HashSet::new();
        for chunk in ids.chunks(512) {
            let keys: Vec<Key> = chunk
                .iter()
                .map(|&id| will_primary_key(self.table, id))
                .collect();
            let recs = kv.multi_get(&keys).await?;
            for (&id, rec) in chunk.iter().zip(recs) {
                if rec.is_some() {
                    present.insert(id);
                }
            }
        }
        Ok(present)
    }

    /// Monotonically project an authoritative KV `WillDecision` forward into `NS_INDEX` (`b"W"` + `b"T"`).
    pub async fn sync_will_work_from_decision(
        &self,
        client_id: &str,
        will_id: Uuid,
        decision: WillDecision,
        kv_revision: u64,
        now_ms: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, will_id);
        let (target_state, session_epoch, delay_secs, closed_at_ms, due_at_ms, next_wake_ms) =
            match decision {
                WillDecision::Armed {
                    session_epoch,
                    delay_secs,
                    ..
                } => (
                    WorkState::Armed,
                    Some(session_epoch),
                    delay_secs,
                    None,
                    None,
                    None,
                ),
                WillDecision::Waiting {
                    session_epoch,
                    delay_secs,
                    closed_at_ms,
                    due_at_ms,
                    ..
                } => (
                    WorkState::Waiting,
                    Some(session_epoch),
                    delay_secs,
                    Some(closed_at_ms),
                    Some(due_at_ms),
                    Some(due_at_ms),
                ),
                WillDecision::Ready {
                    session_epoch,
                    closed_at_ms,
                    due_at_ms,
                    ..
                } => (
                    WorkState::Ready,
                    Some(session_epoch),
                    0u32,
                    Some(closed_at_ms),
                    Some(due_at_ms),
                    Some(now_ms),
                ),
                WillDecision::Cancelled { session_epoch, .. } => (
                    WorkState::Cleanup,
                    Some(session_epoch),
                    0u32,
                    None,
                    None,
                    Some(now_ms),
                ),
                WillDecision::Aborted { .. } => {
                    (WorkState::Cleanup, None, 0u32, None, None, Some(now_ms))
                }
            };

        for attempt in 0..MAX_CAS_RETRIES {
            let (prev, next, cond) = match kv.get(&pkey).await? {
                Some(rec) => {
                    let cur = decode_will_work(rec.value)?;
                    if kv_revision < cur.kv_revision || target_state <= cur.state {
                        return Ok(());
                    }
                    let next = WillWork {
                        will_id,
                        client_id: cur.client_id.clone(),
                        session_epoch: session_epoch.or(cur.session_epoch),
                        state: target_state,
                        delay_secs: if delay_secs > 0 {
                            delay_secs
                        } else {
                            cur.delay_secs
                        },
                        created_at_ms: cur.created_at_ms,
                        closed_at_ms: closed_at_ms.or(cur.closed_at_ms),
                        due_at_ms: due_at_ms.or(cur.due_at_ms),
                        next_wake_ms,
                        retry_count: 0,
                        work_version: cur.work_version.saturating_add(1),
                        kv_revision: cur.kv_revision.max(kv_revision),
                        owner_broker_id: cur.owner_broker_id,
                        owner_incarnation_id: cur.owner_incarnation_id,
                    };
                    (Some(cur), next, Condition::Revision(rec.revision))
                }
                None => {
                    let next = WillWork {
                        will_id,
                        client_id: client_id.to_owned(),
                        session_epoch,
                        state: target_state,
                        delay_secs,
                        created_at_ms: now_ms,
                        closed_at_ms,
                        due_at_ms,
                        next_wake_ms,
                        retry_count: 0,
                        work_version: 1,
                        kv_revision,
                        owner_broker_id: None,
                        owner_incarnation_id: None,
                    };
                    (None, next, Condition::Absent)
                }
            };

            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(pkey.clone(), encode_will_work(&next)?).when(cond)],
                )
                .await
            {
                Ok(_) => {
                    self.update_will_secondary_indexes(prev.as_ref(), Some(&next))
                        .await?;
                    return Ok(());
                }
                Err(KvError::Conflict { .. }) if attempt + 1 < MAX_CAS_RETRIES => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    async fn update_will_secondary_indexes(
        &self,
        prev: Option<&WillWork>,
        next: Option<&WillWork>,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        if let Some(p) = prev {
            if let Some(old_wake) = p.next_wake_ms
                && next.is_none_or(|n| n.state != p.state || n.next_wake_ms != Some(old_wake))
            {
                self.delete_best_effort(will_wake_key(self.table, p.state, old_wake, p.will_id))
                    .await;
            }
            if p.state == WorkState::Staging
                && next.is_none_or(|n| n.state != WorkState::Staging)
                && let (Some(b), Some(inc)) = (p.owner_broker_id, p.owner_incarnation_id)
            {
                self.delete_best_effort(owner_staging_will_key(
                    self.table,
                    b,
                    inc,
                    &p.client_id,
                    p.will_id,
                ))
                .await;
            }
        }
        if let Some(n) = next
            && let Some(new_wake) = n.next_wake_ms
            && prev.is_none_or(|p| p.state != n.state || p.next_wake_ms != Some(new_wake))
        {
            kv.put(
                Uuid::new_v4(),
                will_wake_key(self.table, n.state, new_wake, n.will_id),
                Bytes::new(),
            )
            .await?;
        }
        Ok(())
    }

    pub async fn list_will_work(
        &self,
        state: WorkState,
        now_ms: u64,
        after: Option<(u64, Uuid)>,
        limit: u32,
    ) -> Result<WillWorkPage, BrokerError> {
        let kv = self.client()?;
        let mut start = BytesMut::with_capacity(27);
        start.put_u8(TAG_WILL_WAKE);
        start.put_u8(state as u8);
        if let Some((wake, id)) = after {
            start.put_u64(wake);
            start.put_slice(id.as_bytes());
            start.put_u8(0);
        }
        let end = if now_ms == u64::MAX {
            Bytes::from(vec![TAG_WILL_WAKE, (state as u8).saturating_add(1)])
        } else {
            let mut b = BytesMut::with_capacity(10);
            b.put_u8(TAG_WILL_WAKE);
            b.put_u8(state as u8);
            b.put_u64(now_ms + 1);
            b.freeze()
        };
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut parsed = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            if key.partition.key.len() != 26
                || key.partition.key[0] != TAG_WILL_WAKE
                || key.partition.key[1] != state as u8
            {
                continue;
            }
            let wake = u64::from_be_bytes(key.partition.key[2..10].try_into().unwrap());
            let Ok(id) = Uuid::from_slice(&key.partition.key[10..26]) else {
                continue;
            };
            parsed.push((key, wake, id));
        }
        let next = if parsed.len() == limit as usize {
            parsed.last().map(|&(_, wake, id)| (wake, id))
        } else {
            None
        };
        if parsed.is_empty() {
            return Ok(WillWorkPage {
                rows: Vec::new(),
                next,
            });
        }
        let pkeys: Vec<Key> = parsed
            .iter()
            .map(|(_, _, id)| will_primary_key(self.table, *id))
            .collect();
        let recs = kv.multi_get(&pkeys).await?;
        let mut valid = Vec::with_capacity(parsed.len());
        for ((wkey, wake, id), rec_opt) in parsed.into_iter().zip(recs) {
            match rec_opt {
                Some(rec) => match decode_will_work(rec.value) {
                    Ok(work) if work.state == state && work.next_wake_ms == Some(wake) => {
                        valid.push(work);
                    }
                    Ok(_) => self.delete_best_effort(wkey).await,
                    Err(e) => {
                        log::error!("skipping malformed MQTT Will {id} in {state:?}: {e}");
                    }
                },
                None => self.delete_best_effort(wkey).await,
            }
        }
        Ok(WillWorkPage { rows: valid, next })
    }

    pub async fn queue_will_cleanup(
        &self,
        work: &WillWork,
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, work.will_id);
        let Some(rec) = kv.get(&pkey).await? else {
            return Ok(false);
        };
        let cur = decode_will_work(rec.value)?;
        if cur.state != work.state
            || cur.work_version != work.work_version
            || (cur.state == WorkState::Staging && cur.next_wake_ms.is_none_or(|w| w > now_ms))
        {
            return Ok(false);
        }
        let next = WillWork {
            state: WorkState::Cleanup,
            next_wake_ms: Some(now_ms),
            retry_count: 0,
            work_version: cur.work_version.saturating_add(1),
            ..cur.clone()
        };
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(pkey, encode_will_work(&next)?)
                    .when(Condition::Revision(rec.revision))],
            )
            .await
        {
            Ok(_) => {
                self.update_will_secondary_indexes(Some(&cur), Some(&next))
                    .await?;
                Ok(true)
            }
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn retry_will(
        &self,
        work: &WillWork,
        next_wake_ms: u64,
    ) -> Result<bool, BrokerError> {
        if !matches!(work.state, WorkState::Ready | WorkState::Cleanup) {
            return Ok(false);
        }
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, work.will_id);
        let Some(rec) = kv.get(&pkey).await? else {
            return Ok(false);
        };
        let cur = decode_will_work(rec.value)?;
        if cur.state != work.state || cur.work_version != work.work_version {
            return Ok(false);
        }
        let next = WillWork {
            next_wake_ms: Some(next_wake_ms),
            retry_count: cur.retry_count.saturating_add(1),
            work_version: cur.work_version.saturating_add(1),
            ..cur.clone()
        };
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(pkey, encode_will_work(&next)?)
                    .when(Condition::Revision(rec.revision))],
            )
            .await
        {
            Ok(_) => {
                self.update_will_secondary_indexes(Some(&cur), Some(&next))
                    .await?;
                Ok(true)
            }
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn remove_will_work(&self, work: &WillWork) -> Result<bool, BrokerError> {
        if work.state != WorkState::Cleanup {
            return Ok(false);
        }
        let kv = self.client()?;
        let pkey = will_primary_key(self.table, work.will_id);
        let Some(rec) = kv.get(&pkey).await? else {
            return Ok(false);
        };
        let cur = decode_will_work(rec.value)?;
        if cur.state != WorkState::Cleanup || cur.work_version != work.work_version {
            return Ok(false);
        }
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::delete(pkey).when(Condition::Revision(rec.revision))],
            )
            .await
        {
            Ok(_) => {
                self.update_will_secondary_indexes(Some(&cur), None).await?;
                Ok(true)
            }
            Err(KvError::Conflict { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Bounded sample of Will work counts by state (0..=4) and oldest overdue `due_at_ms`.
    pub async fn sample_will_backlog(&self, now_ms: u64) -> Result<([u64; 5], u64), BrokerError> {
        let kv = self.client()?;
        let rows = self
            .scan_range_bounded(
                kv,
                Bytes::from(vec![TAG_WILL_PRIMARY]),
                Bytes::from(vec![TAG_WILL_PRIMARY + 1]),
                4096,
            )
            .await?;
        let mut counts = [0u64; 5];
        let mut overdue = 0u64;
        for (_, rec) in rows {
            if let Ok(work) = decode_will_work(rec.value) {
                counts[work.state as usize] += 1;
                if matches!(work.state, WorkState::Waiting | WorkState::Ready)
                    && let Some(due) = work.due_at_ms
                {
                    overdue = overdue.max(now_ms.saturating_sub(due));
                }
            }
        }
        Ok((counts, overdue))
    }

    /// Exact count of all Will work rows (used by tests & metrics).
    pub async fn count_will_work(&self) -> Result<u64, BrokerError> {
        let (counts, _) = self.sample_will_backlog(0).await?;
        Ok(counts.iter().sum())
    }

    /// Force-expire all `Staging` Will wake times for `client_id` (test helper).
    pub async fn expire_staging_wills_for_client(
        &self,
        client_id: &str,
        new_wake_ms: u64,
    ) -> Result<u64, BrokerError> {
        let kv = self.client()?;
        let rows = self
            .scan_range_bounded(
                kv,
                Bytes::from(vec![TAG_WILL_PRIMARY]),
                Bytes::from(vec![TAG_WILL_PRIMARY + 1]),
                4096,
            )
            .await?;
        let mut updated = 0u64;
        for (pkey, rec) in rows {
            let Ok(cur) = decode_will_work(rec.value) else {
                continue;
            };
            if cur.state != WorkState::Staging || cur.client_id != client_id {
                continue;
            }
            let next = WillWork {
                next_wake_ms: Some(new_wake_ms),
                work_version: cur.work_version.saturating_add(1),
                ..cur.clone()
            };
            match kv
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(pkey, encode_will_work(&next)?)
                        .when(Condition::Revision(rec.revision))],
                )
                .await
            {
                Ok(_) => {
                    self.update_will_secondary_indexes(Some(&cur), Some(&next))
                        .await?;
                    updated += 1;
                }
                Err(KvError::Conflict { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(updated)
    }

    // -------------------------------------------------------------------------
    // M6c: Generation Purge Queue (`b"G"`, `b"P"`)
    // -------------------------------------------------------------------------

    pub async fn enqueue_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        created_at_ms: u64,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        if generation.is_nil() || client_id.is_empty() {
            return Ok(());
        }
        let kv = self.client()?;
        let gkey = purge_primary_key(self.table, client_id, generation);
        let rec = PurgeRecord {
            created_at_ms,
            next_wake_ms,
            retry_count: 0,
        };
        match kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(gkey, rec.encode()).when(Condition::Absent)],
            )
            .await
        {
            Ok(_) => {
                kv.put(
                    Uuid::new_v4(),
                    purge_wake_key(self.table, next_wake_ms, client_id, generation),
                    Bytes::new(),
                )
                .await?;
                Ok(())
            }
            Err(KvError::Conflict { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn list_due_purge_work(
        &self,
        cutoff_ms: u64,
        after: Option<(u64, &str, Uuid)>,
        limit: u32,
    ) -> Result<Vec<PurgeWork>, BrokerError> {
        let kv = self.client()?;
        let mut start = BytesMut::with_capacity(48);
        start.put_u8(TAG_PURGE_WAKE);
        if let Some((wake, cid, gen_id)) = after {
            start.put_u64(wake);
            start.put_u16(cid.len() as u16);
            start.put_slice(cid.as_bytes());
            start.put_slice(gen_id.as_bytes());
            start.put_u8(0);
        }
        let end = if cutoff_ms == u64::MAX {
            Bytes::from(vec![TAG_PURGE_WAKE + 1])
        } else {
            let mut b = BytesMut::with_capacity(9);
            b.put_u8(TAG_PURGE_WAKE);
            b.put_u64(cutoff_ms + 1);
            b.freeze()
        };
        let rows = self
            .scan_range_bounded(kv, start.freeze(), end, limit as usize)
            .await?;
        let mut items = Vec::with_capacity(rows.len());
        for (key, _) in rows {
            let raw = &key.partition.key;
            if raw.len() < 27 || raw[0] != TAG_PURGE_WAKE {
                continue;
            }
            let wake = u64::from_be_bytes(raw[1..9].try_into().unwrap());
            let cid_len = u16::from_be_bytes(raw[9..11].try_into().unwrap()) as usize;
            if raw.len() != 11 + cid_len + 16 {
                continue;
            }
            let Ok(cid) = std::str::from_utf8(&raw[11..11 + cid_len]).map(str::to_owned) else {
                continue;
            };
            let Ok(gen_id) = Uuid::from_slice(&raw[11 + cid_len..]) else {
                continue;
            };
            items.push((key, wake, cid, gen_id));
        }
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let gkeys: Vec<Key> = items
            .iter()
            .map(|(_, _, cid, g)| purge_primary_key(self.table, cid, *g))
            .collect();
        let recs = kv.multi_get(&gkeys).await?;
        let mut out = Vec::with_capacity(items.len());
        for ((wkey, wake, cid, gen_id), rec_opt) in items.into_iter().zip(recs) {
            match rec_opt {
                Some(rec) => match PurgeRecord::decode(rec.value) {
                    Ok(pr) if pr.next_wake_ms == wake => out.push(PurgeWork {
                        client_id: cid,
                        generation: gen_id,
                        created_at_ms: pr.created_at_ms,
                        next_wake_ms: pr.next_wake_ms,
                        retry_count: pr.retry_count,
                    }),
                    _ => self.delete_best_effort(wkey).await,
                },
                None => self.delete_best_effort(wkey).await,
            }
        }
        Ok(out)
    }

    pub async fn retry_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
        next_wake_ms: u64,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let gkey = purge_primary_key(self.table, client_id, generation);
        let Some(rec) = kv.get(&gkey).await? else {
            return Ok(());
        };
        let cur = PurgeRecord::decode(rec.value)?;
        let next = PurgeRecord {
            created_at_ms: cur.created_at_ms,
            next_wake_ms,
            retry_count: cur.retry_count.saturating_add(1),
        };
        if kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(gkey, next.encode()).when(Condition::Revision(rec.revision))],
            )
            .await
            .is_ok()
            && cur.next_wake_ms != next_wake_ms
        {
            self.delete_best_effort(purge_wake_key(
                self.table,
                cur.next_wake_ms,
                client_id,
                generation,
            ))
            .await;
            self.put_best_effort(
                purge_wake_key(self.table, next_wake_ms, client_id, generation),
                Bytes::new(),
            )
            .await;
        }
        Ok(())
    }

    pub async fn remove_purge_work(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<(), BrokerError> {
        let kv = self.client()?;
        let gkey = purge_primary_key(self.table, client_id, generation);
        let Some(rec) = kv.get(&gkey).await? else {
            return Ok(());
        };
        let cur = PurgeRecord::decode(rec.value)?;
        let _ = kv
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::delete(gkey).when(Condition::Revision(rec.revision))],
            )
            .await;
        self.delete_best_effort(purge_wake_key(
            self.table,
            cur.next_wake_ms,
            client_id,
            generation,
        ))
        .await;
        Ok(())
    }

    pub async fn count_purge_work(&self) -> Result<u64, BrokerError> {
        let kv = self.client()?;
        let rows = self
            .scan_range_bounded(
                kv,
                Bytes::from(vec![TAG_PURGE_PRIMARY]),
                Bytes::from(vec![TAG_PURGE_PRIMARY + 1]),
                4096,
            )
            .await?;
        Ok(rows.len() as u64)
    }

    // -------------------------------------------------------------------------
    // Bounded Scan::Range helper with StaleCursor restart
    // -------------------------------------------------------------------------

    async fn scan_range_bounded(
        &self,
        kv: &PartitionClient,
        start: Bytes,
        end: Bytes,
        max_items: usize,
    ) -> Result<Vec<(Key, broker_kv::Record)>, BrokerError> {
        if start >= end || max_items == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(max_items.min(256));
        let mut cur_start = start;
        let mut cursor = None;
        let mut restarts = 0usize;
        let mut last_key: Option<Key> = None;

        while out.len() < max_items && cur_start < end {
            let remaining = (max_items - out.len()).min(1024);
            let query = Query {
                table: self.table,
                scan: Scan::Range {
                    namespace: NS_INDEX,
                    start: cur_start.clone(),
                    end: end.clone(),
                },
            };
            match kv
                .scan(
                    query,
                    PageLimit {
                        items: remaining,
                        bytes: 2 * 1024 * 1024,
                    },
                    cursor.take(),
                )
                .await
            {
                Ok(page) => {
                    for (k, rec) in page.rows {
                        if last_key.as_ref().is_some_and(|prev| k <= *prev) {
                            continue;
                        }
                        last_key = Some(k.clone());
                        out.push((k, rec));
                        if out.len() >= max_items {
                            return Ok(out);
                        }
                    }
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
                    if let Some(prev) = &last_key {
                        // Restart inclusively at the last partition key; `last_key` skips seen rows.
                        cur_start = prev.partition.key.clone();
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(out)
    }
}

fn next_owner_prefix(broker_id: i32, incarnation_id: u64) -> Bytes {
    let b_ord = encode_i32_ordered(broker_id);
    if let Some(next_inc) = incarnation_id.checked_add(1) {
        let mut buf = BytesMut::with_capacity(13);
        buf.put_u8(TAG_OWNER);
        buf.put_u32(b_ord);
        buf.put_u64(next_inc);
        buf.freeze()
    } else if let Some(next_b) = b_ord.checked_add(1) {
        let mut buf = BytesMut::with_capacity(13);
        buf.put_u8(TAG_OWNER);
        buf.put_u32(next_b);
        buf.put_u64(0);
        buf.freeze()
    } else {
        Bytes::from(vec![TAG_OWNER + 1])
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

    async fn mem_index() -> Arc<IndexStore> {
        let db = Db::builder("index-store-tests", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let ps = Arc::new(
            PartitionStore::from_db(
                db,
                RangePartition {
                    id: PartitionId(1),
                    table: TABLE,
                    lower: None,
                    upper: None,
                },
            )
            .await
            .unwrap(),
        );
        IndexStore::new(PartitionClient::local(ps), TABLE)
    }

    #[tokio::test]
    async fn share_cursor_monotonic_cas_and_all_kv_indexes_roundtrip() {
        let idx = mem_index().await;

        // 1. M6b NS_SHARE_CURSOR monotonic GREATEST
        assert_eq!(
            idx.get_share_cursor("workers", "jobs/#", StreamId(3))
                .await
                .unwrap(),
            None
        );
        idx.upsert_share_cursor_monotonic("workers", "jobs/#", StreamId(3), 50, 1000)
            .await
            .unwrap();
        idx.upsert_share_cursor_monotonic("workers", "jobs/#", StreamId(3), 25, 1001)
            .await
            .unwrap();
        assert_eq!(
            idx.get_share_cursor("workers", "jobs/#", StreamId(3))
                .await
                .unwrap(),
            Some(50)
        );
        idx.upsert_share_cursor_monotonic("workers", "jobs/#", StreamId(3), 75, 1002)
            .await
            .unwrap();
        assert_eq!(
            idx.get_share_cursor("workers", "jobs/#", StreamId(3))
                .await
                .unwrap(),
            Some(75)
        );

        // 2. M6c Session owner + expiry monotonic projection
        let gen1 = Uuid::new_v4();
        let conn_root = SessionRoot {
            generation: gen1,
            session_epoch: 1,
            broker_id: 2,
            incarnation_id: 99,
            conn_id: 7,
            connected: true,
            expiry_secs: 60,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will: None,
        };
        assert!(idx.sync_session_index("c1", &conn_root, 10).await.unwrap());
        // Re-syncing the exact same revision (e.g. concurrent evicted-broker reconcile) is idempotent.
        assert!(idx.sync_session_index("c1", &conn_root, 10).await.unwrap());
        assert_eq!(
            idx.list_connected_owners(None, 16).await.unwrap(),
            vec![(2, 99)]
        );
        assert_eq!(
            idx.list_connected_sessions_by_broker(2, 99, None, 16)
                .await
                .unwrap()
                .len(),
            1
        );

        // Disconnect moves pointer from Owner -> Expiry; stale rev 5 is ignored!
        let disc_root = SessionRoot {
            connected: false,
            disconnected_at_ms: 5000,
            expires_at_ms: Some(15_000),
            ..conn_root.clone()
        };
        assert!(idx.sync_session_index("c1", &disc_root, 12).await.unwrap());
        assert!(!idx.sync_session_index("c1", &conn_root, 5).await.unwrap());
        assert!(
            idx.list_connected_owners(None, 16)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            idx.list_expired_sessions(14_999, None, 16)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            idx.list_expired_sessions(15_000, None, 16)
                .await
                .unwrap()
                .len(),
            1
        );
        idx.delete_session_index_up_to("c1", 12).await.unwrap();
        assert!(
            idx.list_expired_sessions(99_999, None, 16)
                .await
                .unwrap()
                .is_empty()
        );

        // 3. M6c Will work & wake queue + Staging owner index
        let wid = Uuid::new_v4();
        idx.reserve_will("c2", wid, 10, 1000, Some(3), Some(42))
            .await
            .unwrap();
        assert_eq!(
            idx.list_staging_wills_by_owner(3, 42, 16)
                .await
                .unwrap()
                .len(),
            1
        );
        let due_staging = idx
            .list_will_work(WorkState::Staging, 31_000, None, 16)
            .await
            .unwrap();
        assert_eq!(due_staging.rows.len(), 1);
        idx.sync_will_work_from_decision(
            "c2",
            wid,
            WillDecision::Ready {
                generation: gen1,
                session_epoch: 1,
                closed_at_ms: 2000,
                due_at_ms: 2000,
            },
            20,
            2000,
        )
        .await
        .unwrap();
        assert!(
            idx.list_staging_wills_by_owner(3, 42, 16)
                .await
                .unwrap()
                .is_empty()
        );
        let due_ready = idx
            .list_will_work(WorkState::Ready, 2000, None, 16)
            .await
            .unwrap();
        assert_eq!(due_ready.rows.len(), 1);
        assert!(
            idx.queue_will_cleanup(&due_ready.rows[0], 2001)
                .await
                .unwrap()
        );
        let cleanup = idx.load_will_work(wid).await.unwrap().unwrap();
        assert!(idx.remove_will_work(&cleanup).await.unwrap());
        assert!(idx.load_will_work(wid).await.unwrap().is_none());

        // 4. M6c Generation purge queue
        idx.enqueue_purge_work("c1", gen1, 500, 500).await.unwrap();
        assert_eq!(idx.count_purge_work().await.unwrap(), 1);
        let due_purge = idx.list_due_purge_work(500, None, 16).await.unwrap();
        assert_eq!(due_purge.len(), 1);
        idx.retry_purge_work("c1", gen1, 900).await.unwrap();
        assert!(
            idx.list_due_purge_work(899, None, 16)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            idx.list_due_purge_work(900, None, 16).await.unwrap().len(),
            1
        );
        idx.remove_purge_work("c1", gen1).await.unwrap();
        assert_eq!(idx.count_purge_work().await.unwrap(), 0);
    }
}

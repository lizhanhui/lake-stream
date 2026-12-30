//! Binary value codecs for `NS_INDEX = 6` discovery and wake queue records.

use broker_core::errors::BrokerError;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::session_store::SessionRoot;
use crate::store::{MAX_CLIENT_ID_BYTES, SessionLease};
use crate::will::{WillWork, WorkState};

use super::{CODEC_VERSION, check_size, corrupt};

/// Flip the sign bit so `i32` values sort in exact numerical order as big-endian `u32`.
#[inline]
pub(super) fn encode_i32_ordered(v: i32) -> u32 {
    (v as u32) ^ 0x8000_0000
}

#[inline]
pub(super) fn decode_i32_ordered(v: u32) -> i32 {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ClientIndexPointer {
    pub(super) kv_revision: u64,
    pub(super) connected: bool,
    pub(super) broker_id: i32,
    pub(super) incarnation_id: u64,
    pub(super) expires_at_ms: Option<u64>,
}

impl ClientIndexPointer {
    pub(super) fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(32);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.kv_revision);
        buf.put_u8(u8::from(self.connected));
        buf.put_i32(self.broker_id);
        buf.put_u64(self.incarnation_id);
        put_opt_u64(&mut buf, self.expires_at_ms);
        buf.freeze()
    }

    pub(super) fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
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
pub(super) struct SessionIndexValue {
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
    pub(super) fn from_root(root: &SessionRoot, kv_revision: u64) -> Self {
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

    pub(super) fn into_lease(self) -> SessionLease {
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

    pub(super) fn encode(&self) -> Bytes {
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

    pub(super) fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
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
pub(super) struct PurgeRecord {
    pub(super) created_at_ms: u64,
    pub(super) next_wake_ms: u64,
    pub(super) retry_count: u32,
}

impl PurgeRecord {
    pub(super) fn encode(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(21);
        buf.put_u8(CODEC_VERSION);
        buf.put_u64(self.created_at_ms);
        buf.put_u64(self.next_wake_ms);
        buf.put_u32(self.retry_count);
        buf.freeze()
    }

    pub(super) fn decode(mut src: Bytes) -> Result<Self, BrokerError> {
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

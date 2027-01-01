//! Partition KV stores for M6b (`NS_SHARE_CURSOR = 5`) and M6c (`NS_INDEX = 6`),
//! eliminating all direct MySQL / `sqlx` dependencies from `protocol-mqtt`.
//!
//! ## Namespace 5 — `NS_SHARE_CURSOR` (M6b)
//! - `PartitionKey`: `share_group_len:u16_be || share_group_utf8 || topic_filter_utf8`
//! - `RowKey`: `b"c" || stream_id:u32_be`
//! - `Value`: `CursorRecord` (`v1 || ack_offset:u64_be || updated_at_ms:u64_be`)
//!
//! ## Namespace 6 — `NS_INDEX` (M6c Discovery & Wake Queues)
//! All entries are lightweight, revision-fenced, self-healing pointers over `NS_SESSION`,
//! prefixed with a 2-byte lowercase hex `index_shard(client_id)` (`"00".."1d"`):
//! - `shard || b"C" || client_id` / `b"p"`: per-ClientID monotonic `kv_revision` index pointer
//! - `shard || b"O" || broker_ord:u32_be || inc:u64_be || (b's'|b'w') || client_id` / `b"s"` or `b"w"||will_id`: owner index
//! - `shard || b"E" || expires_at_ms:u64_be || client_id` / `b"e"`: session expiry queue
//! - `shard || b"W" || will_id[16]` / `b"w"`: primary `WillWork` record
//! - `shard || b"T" || state:u8 || next_wake_ms:u64_be || will_id[16]` / `b"i"`: Will wake queue
//! - `shard || b"G" || cid_len:u16_be || client_id || gen[16]` / `b"g"`: primary `PurgeWork` record
//! - `shard || b"P" || next_wake_ms:u64_be || cid_len:u16_be || client_id || gen[16]` / `b"p"`: purge wake queue

mod codecs;
mod keys;
mod purge;
mod scan;
mod session;
mod will;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use bytes::Bytes;
use common::types::StreamId;
use partition_client::{Condition, Error as KvError, Key, Mutation, PartitionClient, TableId};
use uuid::Uuid;

use crate::session_store::CursorRecord;

pub use codecs::{decode_will_work, encode_will_work};
pub use keys::share_cursor_key;
pub use scan::SHARD_SCAN_CONCURRENCY;

/// Namespace for shared-subscription cursors (`$share/{group}/{filter}`, M6b).
pub const NS_SHARE_CURSOR: u16 = 5;
/// Namespace for KV secondary discovery & wake indexes (M6c).
pub const NS_INDEX: u16 = 6;

pub(super) const CODEC_VERSION: u8 = 1;
pub(super) const MAX_CAS_RETRIES: usize = 8;
pub(super) const MAX_STALE_CURSOR_RESTARTS: usize = 16;

pub(super) const TAG_CLIENT_PTR: u8 = b'C';
pub(super) const TAG_EXPIRY: u8 = b'E';
pub(super) const TAG_PURGE_PRIMARY: u8 = b'G';
pub(super) const TAG_OWNER: u8 = b'O';
pub(super) const TAG_PURGE_WAKE: u8 = b'P';
pub(super) const TAG_WILL_WAKE: u8 = b'T';
pub(super) const TAG_WILL_PRIMARY: u8 = b'W';

pub(super) fn corrupt(message: &'static str) -> BrokerError {
    InternalSnafu { message }.build()
}

pub(super) fn check_size(actual_bytes: usize, max_bytes: usize) -> Result<(), BrokerError> {
    if actual_bytes > max_bytes {
        return MessageTooLargeSnafu {
            actual_bytes,
            max_bytes,
        }
        .fail();
    }
    Ok(())
}

/// Partition KV store for `NS_SHARE_CURSOR = 5` and `NS_INDEX = 6`.
#[derive(Clone)]
pub struct IndexStore {
    pub(super) kv: Option<PartitionClient>,
    pub(super) table: TableId,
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

    pub(super) fn client(&self) -> Result<&PartitionClient, BrokerError> {
        self.kv.as_ref().ok_or_else(|| {
            InvalidConfigSnafu {
                message: "redirect-only MQTT listener has no index KV client",
            }
            .build()
        })
    }

    pub(super) async fn put_best_effort(&self, key: Key, val: Bytes) {
        if let Ok(kv) = self.client() {
            let _ = kv.put(Uuid::new_v4(), key, val).await;
        }
    }

    pub(super) async fn delete_best_effort(&self, key: Key) {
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
}

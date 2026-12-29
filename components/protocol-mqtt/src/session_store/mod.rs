//! Partition KV session state store (`NS_SESSION = 4`) for MQTT v3.1.1 / v5.0 (M6a).
//!
//! Every per-`ClientID` record—session root (`b"s"`), Will lifecycle decisions
//! (`b"w" || will_id`), generation purge tombstones (`b"x" || gen`), and generation-scoped
//! child rows (`b"g" || gen || {S,C,F,I,K,Q}`)—shares one `(TableId, NS_SESSION, client_id)`
//! atomic group in `broker-kv`.
//!
//! No KV TTL is set on any `NS_SESSION` row: lifecycle transitions, session expiry, Will
//! decisions, and generation cleanup are strictly driven by explicit revision-fenced CAS.

use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::errors::{BrokerError, InternalSnafu, InvalidConfigSnafu, MessageTooLargeSnafu};
use broker_kv::{
    Error as KvError, Key, Mutation, MutationAction, PageLimit, PartitionClient, Query, Record,
    Scan, TableId, ordered,
};
use bytes::{BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::retained::MAX_WAL_FRAME_BYTES;
use crate::store::MAX_CLIENT_ID_BYTES;
use crate::will::covers_mqtt_objects;

mod inflight;
mod inflight_batch;
mod keys;
mod purge;
mod records;
mod subscriptions;

pub use keys::{
    SessionRowKey, cursor_key, filter_floor_key, gen_row_range, inflight_chunk_key,
    inflight_out_key, parse_session_partition_client_id, parse_session_row_key, purge_marker_key,
    qos2_in_key, root_key, session_partition, subscription_key, will_decision_key,
};
pub use records::{
    AttachedWill, CursorRecord, FilterFloorRecord, InflightChunkRecord, InflightOutManifest,
    InflightPayloadStorage, PurgeMarker, SessionRoot, WillDecision, decode_qos2_in,
    decode_subscription, encode_qos2_in, encode_subscription,
};

#[cfg(test)]
mod tests;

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
}

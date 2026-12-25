//! Typed MySQL / OceanBase state store for stateless MQTT sessions, subscriptions, cursors,
//! QoS 1/2 inflight tracking, and Wills.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use broker_core::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use broker_core::metadata::{BrokerMetadataStore, is_retryable_mysql_lock_error};
use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use snafu::ResultExt;
use sqlx::{MySql, MySqlPool, Row, Transaction};
use uuid::Uuid;

use crate::retained::RetainedIntent;

const MAX_TXN_RETRIES: usize = 8;

mod decisions;
mod sessions;
pub(crate) use decisions::CloseDecision;
pub(crate) use sessions::SocketId;
pub use sessions::{DisconnectOutcome, LeaseAcquireOutcome, OrphanRecoveryOutcome, PendingClose};

/// Maximum UTF-8 byte length for `broker_mqtt_session.client_id` (`VARBINARY(255)`).
pub const MAX_CLIENT_ID_BYTES: usize = 255;
/// Maximum UTF-8 byte length for MQTT topics and filters (`VARBINARY(512)`).
pub const MAX_TOPIC_BYTES: usize = 512;
/// Maximum UTF-8 byte length for `$share/{group}` names (`VARBINARY(255)`).
pub const MAX_SHARE_GROUP_BYTES: usize = 255;

/// Authoritative session ownership & epoch-fencing lease stored in `broker_mqtt_session`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLease {
    pub session_epoch: u64,
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
    pub connected: bool,
    pub expiry_secs: u32,
    pub disconnected_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub active_will_id: Option<Uuid>,
}

/// Durable subscription record stored in `broker_mqtt_subscription`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurableSub {
    pub max_qos: u8,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
    pub sub_id: Option<u32>,
    /// Server timestamp (ms) when this filter was subscribed.
    pub subscribed_at_ms: u64,
}

/// Outbound QoS 1/2 inflight packet step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum InflightStep {
    PublishSent = 1,
    PubrelSent = 2,
}

impl InflightStep {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::PublishSent),
            2 => Some(Self::PubrelSent),
            _ => None,
        }
    }
}

/// Outbound unacked QoS 1/2 packet record stored in `broker_mqtt_inflight`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightOut {
    pub step: InflightStep,
    pub qos: u8,
    pub retain: bool,
    pub stream_id: Option<StreamId>,
    pub offset: u64,
    pub topic: String,
    pub meta: MqttRecordMetadata,
    pub sub_ids: Vec<u32>,
    pub payload: Bytes,
}

/// Durable progress stage for an inbound QoS 2 exchange in `broker_mqtt_qos2_in`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Qos2Stage {
    /// Initial reservation before `publish_mqtt`.
    Reserved = 0,
    /// `publish_mqtt` committed; retained KV mutation is still pending completion.
    Published = 1,
    /// All required effects committed; safe to acknowledge `PUBREC`.
    Completed = 2,
}

impl Qos2Stage {
    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Reserved,
            1 => Self::Published,
            _ => Self::Completed,
        }
    }
}

/// Inbound QoS 2 deduplication & durable retained-intent marker stored in `broker_mqtt_qos2_in`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InflightIn {
    pub stream_id: StreamId,
    pub offset: u64,
    pub session_epoch: u64,
    pub stage: Qos2Stage,
    pub retain_intent: Option<RetainedIntent>,
}

/// Outcome of atomic epoch-fenced QoS 2 inbound reservation (`MQTT-012`, `MQTT-013`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2ReserveOutcome {
    /// Fresh marker inserted at `Qos2Stage::Reserved`; caller owns this `packet_id`.
    Reserved,
    /// Marker already exists (`1062` duplicate key); caller inspects `stage` & `retain_intent`
    /// to resume an incomplete retained update or ACK a completed exchange without re-appending.
    AlreadyExists(InflightIn),
    /// Session lease was superseded by a newer `session_epoch`; caller must abort.
    EpochMismatch,
}

/// Outcome of epoch-fenced QoS 2 inbound marker deletion (`PUBREL` / rollback).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2DeleteOutcome {
    Deleted,
    NotFound,
    EpochMismatch,
}

/// Immutable Will input staged before [`MqttStateStore::acquire_session_lease`].
#[derive(Debug, Clone)]
pub struct NewWill {
    pub delay_secs: u32,
    /// Relative Will Message Expiry Interval (seconds) computed from Will publish time (§3.1.3.2.4).
    pub message_expiry_secs: Option<u32>,
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub payload: Bytes,
}

/// Shared MySQL / OceanBase state store for MQTT metadata.
#[derive(Clone)]
pub struct MqttStateStore {
    pool: MySqlPool,
    pub(crate) socket: Option<SocketId>,
    /// Deterministic test failpoints.
    fail_next_qos2_in_inserts: Arc<AtomicUsize>,
    fail_next_disconnects: Arc<AtomicUsize>,
    fail_next_orphan_recoveries: Arc<AtomicUsize>,
}

impl MqttStateStore {
    pub fn new(metadata: &BrokerMetadataStore) -> Self {
        Self {
            pool: metadata.pool().clone(),
            socket: None,
            fail_next_qos2_in_inserts: Arc::new(AtomicUsize::new(0)),
            fail_next_disconnects: Arc::new(AtomicUsize::new(0)),
            fail_next_orphan_recoveries: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    /// Arm a deterministic transient failure on the next `count` calls to
    /// [`Self::reserve_qos2_in`] (used by MQTT-009 fault-injection regression tests).
    pub fn arm_fail_qos2_in_inserts(&self, count: usize) {
        self.fail_next_qos2_in_inserts
            .store(count, Ordering::Relaxed);
    }

    /// Arm a deterministic transient failure on the next `count` calls to
    /// [`Self::disconnect_session`] (used by MQTT-011 regression tests).
    pub fn arm_fail_disconnects(&self, count: usize) {
        self.fail_next_disconnects.store(count, Ordering::Relaxed);
    }

    /// Arm a deterministic transient failure on the next `count` calls to
    /// [`Self::recover_orphaned_session`] (used by MQTT-011 regression tests).
    pub fn arm_fail_orphan_recoveries(&self, count: usize) {
        self.fail_next_orphan_recoveries
            .store(count, Ordering::Relaxed);
    }

    // -------------------------------------------------------------------------
    // Sessions
    // -------------------------------------------------------------------------

    /// Load the current session lease row for `client_id`.
    pub async fn load_session(&self, client_id: &str) -> Result<Option<SessionLease>, BrokerError> {
        let row = sqlx::query(
            "SELECT session_epoch, broker_id, incarnation_id, conn_id, connected, \
                    expiry_secs, disconnected_at_ms, expires_at_ms, active_will_id \
             FROM broker_mqtt_session WHERE client_id = ?",
        )
        .bind(client_id.as_bytes())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "load broker_mqtt_session",
        })?;
        match row {
            Some(r) => Ok(Some(decode_session_row(&r)?)),
            None => Ok(None),
        }
    }

    // -------------------------------------------------------------------------
    // Subscriptions, Cursors, Filter Floors, Share Cursors (all epoch-fenced)
    // -------------------------------------------------------------------------

    pub async fn list_subscriptions(
        &self,
        client_id: &str,
    ) -> Result<Vec<(String, DurableSub)>, BrokerError> {
        let rows = sqlx::query(
            "SELECT topic_filter, max_qos, no_local, retain_as_published, \
                    retain_handling, sub_id, subscribed_at_ms \
             FROM broker_mqtt_subscription WHERE client_id = ?",
        )
        .bind(client_id.as_bytes())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list broker_mqtt_subscription",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let filter_bytes: Vec<u8> = row.try_get("topic_filter").context(DatabaseSnafu {
                message: "decode topic_filter",
            })?;
            let Ok(filter) = String::from_utf8(filter_bytes) else {
                continue;
            };
            let max_qos: u8 = row.try_get("max_qos").context(DatabaseSnafu {
                message: "decode max_qos",
            })?;
            let no_local: i8 = row.try_get("no_local").context(DatabaseSnafu {
                message: "decode no_local",
            })?;
            let retain_as_published: i8 =
                row.try_get("retain_as_published").context(DatabaseSnafu {
                    message: "decode retain_as_published",
                })?;
            let retain_handling: u8 = row.try_get("retain_handling").context(DatabaseSnafu {
                message: "decode retain_handling",
            })?;
            let sub_id: Option<u32> = row.try_get("sub_id").context(DatabaseSnafu {
                message: "decode sub_id",
            })?;
            let subscribed_at_ms: u64 = row.try_get("subscribed_at_ms").context(DatabaseSnafu {
                message: "decode subscribed_at_ms",
            })?;
            out.push((
                filter,
                DurableSub {
                    max_qos,
                    no_local: no_local != 0,
                    retain_as_published: retain_as_published != 0,
                    retain_handling,
                    sub_id,
                    subscribed_at_ms,
                },
            ));
        }
        Ok(out)
    }

    /// Epoch-fenced subscribe persistence (`MQTT-013`). Returns `Ok(false)` if the session was
    /// taken over by a newer epoch.
    pub async fn persist_subscribe_batch(
        &self,
        client_id: &str,
        session_epoch: u64,
        subs: &[(String, DurableSub)],
        cursors: &[(StreamId, u64, u64)],
        filter_floors: &[(String, StreamId, u64, u64)],
    ) -> Result<bool, BrokerError> {
        if subs.is_empty() && cursors.is_empty() && filter_floors.is_empty() {
            return Ok(true);
        }
        retry_lock_txn(client_id, "persist_subscribe_batch", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin persist_subscribe_batch txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            for (filter, dsub) in subs {
                sqlx::query(
                    "INSERT INTO broker_mqtt_subscription \
                     (client_id, topic_filter, max_qos, no_local, retain_as_published, \
                      retain_handling, sub_id, subscribed_at_ms) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
                     ON DUPLICATE KEY UPDATE \
                     max_qos = VALUES(max_qos), \
                     no_local = VALUES(no_local), \
                     retain_as_published = VALUES(retain_as_published), \
                     retain_handling = VALUES(retain_handling), \
                     sub_id = VALUES(sub_id), \
                     subscribed_at_ms = VALUES(subscribed_at_ms)",
                )
                .bind(cid)
                .bind(filter.as_bytes())
                .bind(dsub.max_qos)
                .bind(u8::from(dsub.no_local))
                .bind(u8::from(dsub.retain_as_published))
                .bind(dsub.retain_handling)
                .bind(dsub.sub_id)
                .bind(dsub.subscribed_at_ms)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "upsert broker_mqtt_subscription",
                })?;
            }
            for &(sid, ack_offset, updated_at_ms) in cursors {
                sqlx::query(
                    "INSERT INTO broker_mqtt_cursor \
                     (client_id, stream_id, ack_offset, updated_at_ms) \
                     VALUES (?, ?, ?, ?) \
                     ON DUPLICATE KEY UPDATE \
                     ack_offset = GREATEST(ack_offset, VALUES(ack_offset)), \
                     updated_at_ms = VALUES(updated_at_ms)",
                )
                .bind(cid)
                .bind(sid.0)
                .bind(ack_offset)
                .bind(updated_at_ms)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "upsert initial broker_mqtt_cursor",
                })?;
            }
            for (filter, sid, ack_offset, updated_at_ms) in filter_floors {
                sqlx::query(
                    "INSERT INTO broker_mqtt_filter_floor \
                     (client_id, topic_filter, stream_id, ack_offset, updated_at_ms) \
                     VALUES (?, ?, ?, ?, ?) \
                     ON DUPLICATE KEY UPDATE \
                     ack_offset = GREATEST(ack_offset, VALUES(ack_offset)), \
                     updated_at_ms = VALUES(updated_at_ms)",
                )
                .bind(cid)
                .bind(filter.as_bytes())
                .bind(sid.0)
                .bind(*ack_offset)
                .bind(*updated_at_ms)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "upsert broker_mqtt_filter_floor",
                })?;
            }
            tx.commit().await.context(DatabaseSnafu {
                message: "commit persist_subscribe_batch txn",
            })?;
            Ok(true)
        })
        .await
    }

    /// Epoch-fenced unsubscribe deletion (`MQTT-013`). Returns `Ok(false)` on epoch mismatch.
    pub async fn delete_subscriptions(
        &self,
        client_id: &str,
        session_epoch: u64,
        filters: &[String],
    ) -> Result<bool, BrokerError> {
        if filters.is_empty() {
            return Ok(true);
        }
        retry_lock_txn(client_id, "delete_subscriptions", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin delete_subscriptions txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            for f in filters {
                sqlx::query(
                    "DELETE FROM broker_mqtt_subscription \
                     WHERE client_id = ? AND topic_filter = ?",
                )
                .bind(cid)
                .bind(f.as_bytes())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "delete broker_mqtt_subscription",
                })?;
            }
            tx.commit().await.context(DatabaseSnafu {
                message: "commit delete_subscriptions txn",
            })?;
            Ok(true)
        })
        .await
    }

    pub async fn list_cursors(&self, client_id: &str) -> Result<Vec<(StreamId, u64)>, BrokerError> {
        let rows =
            sqlx::query("SELECT stream_id, ack_offset FROM broker_mqtt_cursor WHERE client_id = ?")
                .bind(client_id.as_bytes())
                .fetch_all(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "list broker_mqtt_cursor",
                })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let sid: u32 = row.try_get("stream_id").context(DatabaseSnafu {
                message: "decode stream_id",
            })?;
            let off: u64 = row.try_get("ack_offset").context(DatabaseSnafu {
                message: "decode ack_offset",
            })?;
            out.push((StreamId(sid), off));
        }
        Ok(out)
    }

    pub async fn has_cursor(
        &self,
        client_id: &str,
        stream_id: StreamId,
    ) -> Result<bool, BrokerError> {
        let row =
            sqlx::query("SELECT 1 FROM broker_mqtt_cursor WHERE client_id = ? AND stream_id = ?")
                .bind(client_id.as_bytes())
                .bind(stream_id.0)
                .fetch_optional(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "check broker_mqtt_cursor existence",
                })?;
        Ok(row.is_some())
    }

    /// Epoch-fenced monotonic cursor flush (`MQTT-013`). Holds `FOR UPDATE` on
    /// `broker_mqtt_session` across the epoch check and `GREATEST` upserts so a kicked zombie
    /// connection can never advance a newer session's cursor floor.
    pub async fn upsert_cursors_monotonic(
        &self,
        client_id: &str,
        session_epoch: u64,
        cursors: &[(StreamId, u64)],
        updated_at_ms: u64,
    ) -> Result<bool, BrokerError> {
        if cursors.is_empty() {
            return Ok(true);
        }
        retry_lock_txn(client_id, "upsert_cursors_monotonic", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin upsert_cursors_monotonic txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            upsert_cursors(&mut tx, cid, cursors, updated_at_ms).await?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit upsert_cursors_monotonic txn",
            })?;
            Ok(true)
        })
        .await
    }

    pub async fn get_filter_floor(
        &self,
        client_id: &str,
        filter: &str,
        stream_id: StreamId,
    ) -> Result<Option<u64>, BrokerError> {
        let row = sqlx::query(
            "SELECT ack_offset FROM broker_mqtt_filter_floor \
             WHERE client_id = ? AND topic_filter = ? AND stream_id = ?",
        )
        .bind(client_id.as_bytes())
        .bind(filter.as_bytes())
        .bind(stream_id.0)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get broker_mqtt_filter_floor",
        })?;
        match row {
            Some(r) => Ok(Some(r.try_get("ack_offset").context(DatabaseSnafu {
                message: "decode filter_floor.ack_offset",
            })?)),
            None => Ok(None),
        }
    }

    /// Epoch-fenced shared-subscription cursor advance (`MQTT-013`).
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_share_cursor(
        &self,
        client_id: &str,
        session_epoch: u64,
        share_group: &str,
        filter: &str,
        stream_id: StreamId,
        ack_offset: u64,
        updated_at_ms: u64,
    ) -> Result<bool, BrokerError> {
        retry_lock_txn(client_id, "upsert_share_cursor", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin upsert_share_cursor txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            sqlx::query(
                "INSERT INTO broker_mqtt_share_cursor \
                 (share_group, topic_filter, stream_id, ack_offset, updated_at_ms) \
                 VALUES (?, ?, ?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                 ack_offset = GREATEST(ack_offset, VALUES(ack_offset)), \
                 updated_at_ms = VALUES(updated_at_ms)",
            )
            .bind(share_group.as_bytes())
            .bind(filter.as_bytes())
            .bind(stream_id.0)
            .bind(ack_offset)
            .bind(updated_at_ms)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "upsert broker_mqtt_share_cursor",
            })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit upsert_share_cursor txn",
            })?;
            Ok(true)
        })
        .await
    }

    // -------------------------------------------------------------------------
    // Outbound Inflight & Inbound QoS 2 Dedup (all epoch-fenced)
    // -------------------------------------------------------------------------

    pub async fn list_inflight_out(
        &self,
        client_id: &str,
    ) -> Result<Vec<(u16, InflightOut)>, BrokerError> {
        let rows = sqlx::query(
            "SELECT packet_id, step, qos, retain, topic, stream_id, stream_offset, \
                    metadata_blob, sub_ids_blob, payload \
             FROM broker_mqtt_inflight WHERE client_id = ?",
        )
        .bind(client_id.as_bytes())
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list broker_mqtt_inflight",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let packet_id: u16 = row.try_get("packet_id").context(DatabaseSnafu {
                message: "decode packet_id",
            })?;
            let step_raw: u8 = row.try_get("step").context(DatabaseSnafu {
                message: "decode step",
            })?;
            let Some(step) = InflightStep::from_u8(step_raw) else {
                continue;
            };
            let qos: u8 = row.try_get("qos").context(DatabaseSnafu {
                message: "decode qos",
            })?;
            let retain: i8 = row.try_get("retain").context(DatabaseSnafu {
                message: "decode retain",
            })?;
            let topic_bytes: Vec<u8> = row.try_get("topic").context(DatabaseSnafu {
                message: "decode topic",
            })?;
            let Ok(topic) = String::from_utf8(topic_bytes) else {
                continue;
            };
            let stream_id: Option<u32> = row.try_get("stream_id").context(DatabaseSnafu {
                message: "decode stream_id",
            })?;
            let stream_offset: u64 = row.try_get("stream_offset").context(DatabaseSnafu {
                message: "decode stream_offset",
            })?;
            let metadata_blob: Vec<u8> = row.try_get("metadata_blob").context(DatabaseSnafu {
                message: "decode inflight.metadata_blob",
            })?;
            let meta = MqttRecordMetadata::decode(&metadata_blob).unwrap_or_default();
            let sub_ids_blob: Vec<u8> = row.try_get("sub_ids_blob").context(DatabaseSnafu {
                message: "decode inflight.sub_ids_blob",
            })?;
            let sub_ids = decode_sub_ids(&sub_ids_blob);
            let payload: Vec<u8> = row.try_get("payload").context(DatabaseSnafu {
                message: "decode payload",
            })?;
            out.push((
                packet_id,
                InflightOut {
                    step,
                    qos,
                    retain: retain != 0,
                    stream_id: stream_id.map(StreamId),
                    offset: stream_offset,
                    topic,
                    meta,
                    sub_ids,
                    payload: Bytes::from(payload),
                },
            ));
        }
        Ok(out)
    }

    /// Epoch-fenced outbound inflight upsert (`MQTT-013`). Returns `Ok(false)` on epoch mismatch.
    pub async fn upsert_inflight_out(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
        inf: &InflightOut,
    ) -> Result<bool, BrokerError> {
        let metadata_blob = inf.meta.encode();
        let sub_ids_blob = encode_sub_ids(&inf.sub_ids);
        retry_lock_txn(client_id, "upsert_inflight_out", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin upsert_inflight_out txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            sqlx::query(
                "INSERT INTO broker_mqtt_inflight \
                 (client_id, packet_id, step, qos, retain, topic, stream_id, stream_offset, \
                  metadata_blob, sub_ids_blob, payload) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON DUPLICATE KEY UPDATE \
                 step = VALUES(step), qos = VALUES(qos), retain = VALUES(retain), \
                 topic = VALUES(topic), stream_id = VALUES(stream_id), \
                 stream_offset = VALUES(stream_offset), \
                 metadata_blob = VALUES(metadata_blob), \
                 sub_ids_blob = VALUES(sub_ids_blob), \
                 payload = VALUES(payload)",
            )
            .bind(cid)
            .bind(packet_id)
            .bind(inf.step as u8)
            .bind(inf.qos)
            .bind(u8::from(inf.retain))
            .bind(inf.topic.as_bytes())
            .bind(inf.stream_id.map(|s| s.0))
            .bind(inf.offset)
            .bind(metadata_blob.as_ref())
            .bind(sub_ids_blob.as_slice())
            .bind(inf.payload.as_ref())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "upsert broker_mqtt_inflight",
            })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit upsert_inflight_out txn",
            })?;
            Ok(true)
        })
        .await
    }

    /// Epoch-fenced outbound inflight delete (`MQTT-013`). Returns `Ok(false)` on epoch mismatch.
    pub async fn delete_inflight_out(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<bool, BrokerError> {
        retry_lock_txn(client_id, "delete_inflight_out", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin delete_inflight_out txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            sqlx::query("DELETE FROM broker_mqtt_inflight WHERE client_id = ? AND packet_id = ?")
                .bind(cid)
                .bind(packet_id)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "delete broker_mqtt_inflight",
                })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit delete_inflight_out txn",
            })?;
            Ok(true)
        })
        .await
    }

    pub async fn get_qos2_in(
        &self,
        client_id: &str,
        packet_id: u16,
    ) -> Result<Option<InflightIn>, BrokerError> {
        let row = sqlx::query(
            "SELECT stream_id, stream_offset, session_epoch, stage, \
                    retain_op_id, retain_timestamp_ms, retain_observed_rev \
             FROM broker_mqtt_qos2_in WHERE client_id = ? AND packet_id = ?",
        )
        .bind(client_id.as_bytes())
        .bind(packet_id)
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "get broker_mqtt_qos2_in",
        })?;
        match row {
            Some(r) => Ok(Some(decode_qos2_in_row(&r)?)),
            None => Ok(None),
        }
    }

    /// Atomically fence on `session_epoch` and reserve an inbound QoS 2 deduplication marker
    /// using a plain `INSERT` (never upserting/zeroing an existing row on duplicate key `1062`,
    /// `MQTT-012` + `MQTT-013`).
    pub async fn reserve_qos2_in(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<Qos2ReserveOutcome, BrokerError> {
        if take_failpoint(&self.fail_next_qos2_in_inserts) {
            return InternalSnafu {
                message: "injected broker_mqtt_qos2_in insert failure",
            }
            .fail();
        }
        retry_lock_txn(client_id, "reserve_qos2_in", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin reserve_qos2_in txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(Qos2ReserveOutcome::EpochMismatch);
            }
            let res = sqlx::query(
                "INSERT INTO broker_mqtt_qos2_in \
                 (client_id, packet_id, stream_id, stream_offset, session_epoch, stage, \
                  retain_op_id, retain_timestamp_ms, retain_observed_rev) \
                 VALUES (?, ?, 0, 0, ?, 0, NULL, NULL, NULL)",
            )
            .bind(cid)
            .bind(packet_id)
            .bind(session_epoch)
            .execute(&mut *tx)
            .await;

            match res {
                Ok(_) => {
                    tx.commit().await.context(DatabaseSnafu {
                        message: "commit reserve_qos2_in txn",
                    })?;
                    Ok(Qos2ReserveOutcome::Reserved)
                }
                Err(e) if is_duplicate_key_sqlx_error(&e) => {
                    let row = sqlx::query(
                        "SELECT stream_id, stream_offset, session_epoch, stage, \
                                retain_op_id, retain_timestamp_ms, retain_observed_rev \
                         FROM broker_mqtt_qos2_in WHERE client_id = ? AND packet_id = ?",
                    )
                    .bind(cid)
                    .bind(packet_id)
                    .fetch_optional(&mut *tx)
                    .await
                    .context(DatabaseSnafu {
                        message: "load existing broker_mqtt_qos2_in",
                    })?;
                    let _ = tx.rollback().await;
                    let Some(r) = row else {
                        return InternalSnafu {
                            message: "broker_mqtt_qos2_in vanished after duplicate key",
                        }
                        .fail();
                    };
                    Ok(Qos2ReserveOutcome::AlreadyExists(decode_qos2_in_row(&r)?))
                }
                Err(e) => Err(BrokerError::Database {
                    message: "insert pending broker_mqtt_qos2_in".to_string(),
                    error: e,
                    location: snafu::GenerateImplicitData::generate(),
                }),
            }
        })
        .await
    }

    /// Epoch-fenced update of a reserved QoS 2 marker after `publish_mqtt` succeeds (`MQTT-012`),
    /// persisting both the progress `stage` and any durable [`RetainedIntent`].
    /// Checks `rows_affected()` and reconciles by re-inserting if the row disappeared while this
    /// session still owns the lease. Returns `Ok(false)` if the session was taken over.
    pub async fn commit_qos2_in(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
        marker: InflightIn,
    ) -> Result<bool, BrokerError> {
        let op_bytes = marker.retain_intent.map(|i| i.op_id.as_bytes().to_vec());
        let ts_ms = marker.retain_intent.map(|i| i.timestamp_ms);
        let obs_rev = marker.retain_intent.map(|i| i.observed_rev);
        retry_lock_txn(client_id, "commit_qos2_in", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin commit_qos2_in txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            let res = sqlx::query(
                "UPDATE broker_mqtt_qos2_in \
                 SET stream_id = ?, stream_offset = ?, session_epoch = ?, stage = ?, \
                     retain_op_id = ?, retain_timestamp_ms = ?, retain_observed_rev = ? \
                 WHERE client_id = ? AND packet_id = ?",
            )
            .bind(marker.stream_id.0)
            .bind(marker.offset)
            .bind(marker.session_epoch)
            .bind(marker.stage as u8)
            .bind(op_bytes.as_deref())
            .bind(ts_ms)
            .bind(obs_rev)
            .bind(cid)
            .bind(packet_id)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "update broker_mqtt_qos2_in",
            })?;
            if res.rows_affected() == 0 {
                // Marker was unexpectedly deleted while we still own `session_epoch`; reconcile
                // the dedup record before replying PUBREC since the append already committed.
                sqlx::query(
                    "INSERT INTO broker_mqtt_qos2_in \
                     (client_id, packet_id, stream_id, stream_offset, session_epoch, stage, \
                      retain_op_id, retain_timestamp_ms, retain_observed_rev) \
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) \
                     ON DUPLICATE KEY UPDATE \
                     stream_id = VALUES(stream_id), stream_offset = VALUES(stream_offset), \
                     session_epoch = VALUES(session_epoch), stage = VALUES(stage), \
                     retain_op_id = VALUES(retain_op_id), \
                     retain_timestamp_ms = VALUES(retain_timestamp_ms), \
                     retain_observed_rev = VALUES(retain_observed_rev)",
                )
                .bind(cid)
                .bind(packet_id)
                .bind(marker.stream_id.0)
                .bind(marker.offset)
                .bind(marker.session_epoch)
                .bind(marker.stage as u8)
                .bind(op_bytes.as_deref())
                .bind(ts_ms)
                .bind(obs_rev)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "reconcile missing broker_mqtt_qos2_in marker",
                })?;
            }
            tx.commit().await.context(DatabaseSnafu {
                message: "commit commit_qos2_in txn",
            })?;
            Ok(true)
        })
        .await
    }

    /// Epoch-fenced transition of an inbound QoS 2 marker to `Qos2Stage::Completed` once both
    /// stream append and retained KV mutation (if any) have durably completed.
    pub async fn complete_qos2_in(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<bool, BrokerError> {
        retry_lock_txn(client_id, "complete_qos2_in", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin complete_qos2_in txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            sqlx::query(
                "UPDATE broker_mqtt_qos2_in SET stage = ? \
                 WHERE client_id = ? AND packet_id = ?",
            )
            .bind(Qos2Stage::Completed as u8)
            .bind(cid)
            .bind(packet_id)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "complete broker_mqtt_qos2_in stage",
            })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit complete_qos2_in txn",
            })?;
            Ok(true)
        })
        .await
    }

    /// Epoch-fenced update of the durable [`RetainedIntent`] on an in-flight QoS 2 row
    /// (used when refreshing `op_id` + `observed_rev` after a fresh-attempt concurrent conflict).
    pub async fn update_qos2_retain_intent(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
        intent: RetainedIntent,
    ) -> Result<bool, BrokerError> {
        let op_bytes = intent.op_id.as_bytes().to_vec();
        retry_lock_txn(client_id, "update_qos2_retain_intent", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin update_qos2_retain_intent txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }
            sqlx::query(
                "UPDATE broker_mqtt_qos2_in \
                 SET stage = ?, retain_op_id = ?, retain_timestamp_ms = ?, retain_observed_rev = ? \
                 WHERE client_id = ? AND packet_id = ?",
            )
            .bind(Qos2Stage::Published as u8)
            .bind(op_bytes.as_slice())
            .bind(intent.timestamp_ms)
            .bind(intent.observed_rev)
            .bind(cid)
            .bind(packet_id)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "update broker_mqtt_qos2_in retain intent",
            })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit update_qos2_retain_intent txn",
            })?;
            Ok(true)
        })
        .await
    }

    /// Epoch-fenced deletion of an inbound QoS 2 dedup marker (`MQTT-013`).
    pub async fn delete_qos2_in(
        &self,
        client_id: &str,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<Qos2DeleteOutcome, BrokerError> {
        retry_lock_txn(client_id, "delete_qos2_in", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin delete_qos2_in txn",
            })?;
            if !self
                .verify_session_epoch_locked(&mut tx, cid, session_epoch)
                .await?
            {
                let _ = tx.rollback().await;
                return Ok(Qos2DeleteOutcome::EpochMismatch);
            }
            let res = sqlx::query(
                "DELETE FROM broker_mqtt_qos2_in WHERE client_id = ? AND packet_id = ?",
            )
            .bind(cid)
            .bind(packet_id)
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete broker_mqtt_qos2_in",
            })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit delete_qos2_in txn",
            })?;
            if res.rows_affected() > 0 {
                Ok(Qos2DeleteOutcome::Deleted)
            } else {
                Ok(Qos2DeleteOutcome::NotFound)
            }
        })
        .await
    }
}

impl MqttStateStore {
    /// Recreated sessions can restart at epoch one. Socket-bound stores also
    /// check the owner tuple under the parent lock for every child mutation.
    async fn verify_session_epoch_locked(
        &self,
        tx: &mut Transaction<'_, MySql>,
        client_id: &[u8],
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        let row = sqlx::query_as::<_, (u64, i32, u64, u64)>(
            "SELECT session_epoch, broker_id, incarnation_id, conn_id FROM broker_mqtt_session \
             WHERE client_id = ? AND connected = 1 FOR UPDATE",
        )
        .bind(client_id)
        .fetch_optional(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "lock MQTT session for child write",
        })?;
        Ok(
            row.is_some_and(|(epoch, broker_id, incarnation_id, conn_id)| {
                epoch == expected_epoch
                    && self.socket.is_none_or(|id| {
                        id == SocketId {
                            broker_id,
                            incarnation_id,
                            conn_id,
                        }
                    })
            }),
        )
    }
}

async fn retry_lock_txn<T, F, Fut>(
    client_id: &str,
    op_name: &str,
    mut f: F,
) -> Result<T, BrokerError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, BrokerError>>,
{
    let mut last_err: Option<BrokerError> = None;
    for attempt in 0..MAX_TXN_RETRIES {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if is_retryable_mysql_lock_error(&e) && attempt + 1 < MAX_TXN_RETRIES => {
                last_err = Some(e);
                let backoff_ms = 5u64 * (1u64 << attempt.min(3));
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        InternalSnafu {
            message: format!("{op_name} retries exhausted for '{client_id}'"),
        }
        .build()
    }))
}

fn take_failpoint(counter: &AtomicUsize) -> bool {
    let mut prev = counter.load(Ordering::Relaxed);
    while prev > 0 {
        match counter.compare_exchange_weak(prev, prev - 1, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(cur) => prev = cur,
        }
    }
    false
}

fn is_duplicate_key_sqlx_error(err: &sqlx::Error) -> bool {
    if let sqlx::Error::Database(db_err) = err {
        matches!(db_err.code().as_deref(), Some("1062") | Some("23000"))
    } else {
        false
    }
}

fn is_retryable_lease_error(err: &BrokerError) -> bool {
    if is_retryable_mysql_lock_error(err) {
        return true;
    }
    if let BrokerError::Database { error, .. } = err {
        return is_duplicate_key_sqlx_error(error);
    }
    false
}

fn decode_session_row(row: &sqlx::mysql::MySqlRow) -> Result<SessionLease, BrokerError> {
    let session_epoch: u64 = row.try_get("session_epoch").context(DatabaseSnafu {
        message: "decode session_epoch",
    })?;
    let broker_id: i32 = row.try_get("broker_id").context(DatabaseSnafu {
        message: "decode broker_id",
    })?;
    let incarnation_id: u64 = row.try_get("incarnation_id").context(DatabaseSnafu {
        message: "decode incarnation_id",
    })?;
    let conn_id: u64 = row.try_get("conn_id").context(DatabaseSnafu {
        message: "decode conn_id",
    })?;
    let connected: i8 = row.try_get("connected").context(DatabaseSnafu {
        message: "decode connected",
    })?;
    let expiry_secs: u32 = row.try_get("expiry_secs").context(DatabaseSnafu {
        message: "decode expiry_secs",
    })?;
    let disconnected_at_ms: u64 = row.try_get("disconnected_at_ms").context(DatabaseSnafu {
        message: "decode disconnected_at_ms",
    })?;
    let expires_at_ms: Option<u64> = row.try_get("expires_at_ms").context(DatabaseSnafu {
        message: "decode expires_at_ms",
    })?;
    let active_will_id = row
        .try_get::<Option<Vec<u8>>, _>("active_will_id")
        .context(DatabaseSnafu {
            message: "decode active Will reference",
        })?
        .map(|raw| {
            Uuid::from_slice(&raw).map_err(|_| {
                InternalSnafu {
                    message: "invalid active Will UUID",
                }
                .build()
            })
        })
        .transpose()?;
    Ok(SessionLease {
        active_will_id,
        session_epoch,
        broker_id,
        incarnation_id,
        conn_id,
        connected: connected != 0,
        expiry_secs,
        disconnected_at_ms,
        expires_at_ms,
    })
}

fn decode_retain_intent(
    op_bytes: Option<&[u8]>,
    timestamp_ms: Option<u64>,
    observed_rev: Option<u64>,
) -> Option<RetainedIntent> {
    let raw = op_bytes?;
    let op_id = Uuid::from_slice(raw).ok()?;
    Some(RetainedIntent {
        op_id,
        timestamp_ms: timestamp_ms?,
        observed_rev: observed_rev?,
    })
}

fn decode_qos2_in_row(r: &sqlx::mysql::MySqlRow) -> Result<InflightIn, BrokerError> {
    let sid: u32 = r.try_get("stream_id").context(DatabaseSnafu {
        message: "decode qos2_in.stream_id",
    })?;
    let offset: u64 = r.try_get("stream_offset").context(DatabaseSnafu {
        message: "decode qos2_in.stream_offset",
    })?;
    let session_epoch: u64 = r.try_get("session_epoch").context(DatabaseSnafu {
        message: "decode qos2_in.session_epoch",
    })?;
    let stage_raw: u8 = r.try_get("stage").context(DatabaseSnafu {
        message: "decode qos2_in.stage",
    })?;
    let retain_op_id: Option<Vec<u8>> = r.try_get("retain_op_id").context(DatabaseSnafu {
        message: "decode qos2_in.retain_op_id",
    })?;
    let retain_timestamp_ms: Option<u64> =
        r.try_get("retain_timestamp_ms").context(DatabaseSnafu {
            message: "decode qos2_in.retain_timestamp_ms",
        })?;
    let retain_observed_rev: Option<u64> =
        r.try_get("retain_observed_rev").context(DatabaseSnafu {
            message: "decode qos2_in.retain_observed_rev",
        })?;
    Ok(InflightIn {
        stream_id: StreamId(sid),
        offset,
        session_epoch,
        stage: Qos2Stage::from_u8(stage_raw),
        retain_intent: decode_retain_intent(
            retain_op_id.as_deref(),
            retain_timestamp_ms,
            retain_observed_rev,
        ),
    })
}

fn encode_sub_ids(ids: &[u32]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(ids.len() * 4);
    for &id in ids {
        buf.extend_from_slice(&id.to_be_bytes());
    }
    buf
}

fn decode_sub_ids(raw: &[u8]) -> Vec<u32> {
    raw.as_chunks::<4>()
        .0
        .iter()
        .map(|&c| u32::from_be_bytes(c))
        .collect()
}

async fn upsert_cursors(
    tx: &mut Transaction<'_, MySql>,
    cid: &[u8],
    cursors: &[(StreamId, u64)],
    updated_at_ms: u64,
) -> Result<(), BrokerError> {
    for &(sid, ack_offset) in cursors {
        sqlx::query(
            "INSERT INTO broker_mqtt_cursor \
                     (client_id, stream_id, ack_offset, updated_at_ms) \
                     VALUES (?, ?, ?, ?) \
                     ON DUPLICATE KEY UPDATE \
                     ack_offset = GREATEST(ack_offset, VALUES(ack_offset)), \
                     updated_at_ms = VALUES(updated_at_ms)",
        )
        .bind(cid)
        .bind(sid.0)
        .bind(ack_offset)
        .bind(updated_at_ms)
        .execute(&mut **tx)
        .await
        .context(DatabaseSnafu {
            message: "upsert broker_mqtt_cursor",
        })?;
    }
    Ok(())
}

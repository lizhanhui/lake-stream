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
/// Lease window (ms) granted to an active immediate-Will or due-Will publisher so the periodic
/// controller sweeper does not concurrently double-publish the same Will message.
pub(crate) const WILL_PUBLISH_LEASE_MS: u64 = 5_000;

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

/// Will message input passed to [`MqttStateStore::acquire_session_lease`].
#[derive(Debug, Clone)]
pub struct NewWill {
    pub delay_secs: u32,
    /// Relative Will Message Expiry Interval (seconds) computed from Will publish time (§3.1.3.2.4).
    pub message_expiry_secs: Option<u32>,
    pub topic: String,
    pub meta: MqttRecordMetadata,
    pub payload: Bytes,
}

/// Persisted Will record loaded from `broker_mqtt_will`.
#[derive(Debug, Clone)]
pub struct StoredWill {
    pub client_id: String,
    pub session_epoch: u64,
    pub delay_secs: u32,
    pub message_expiry_secs: Option<u32>,
    pub topic: String,
    pub meta: MqttRecordMetadata,
    pub payload: Bytes,
    pub fire_at_ms: Option<u64>,
    pub published: bool,
    pub retain_intent: Option<RetainedIntent>,
}

/// Outcome returned by [`MqttStateStore::acquire_session_lease`].
#[derive(Debug, Clone)]
pub struct LeaseAcquireOutcome {
    pub session_epoch: u64,
    pub session_present: bool,
    pub previous_live_owner: Option<(i32, u64)>,
    pub previous_disconnected_at_ms: u64,
}

/// Outcome returned by [`MqttStateStore::disconnect_session`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DisconnectOutcome {
    EpochMismatch,
    Updated { fire_will_immediately: bool },
}

/// Outcome returned by [`MqttStateStore::recover_orphaned_session`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanRecoveryOutcome {
    pub session_epoch: u64,
    pub fire_will_immediately: bool,
}

/// Shared MySQL / OceanBase state store for MQTT metadata.
#[derive(Clone)]
pub struct MqttStateStore {
    pool: MySqlPool,
    /// Deterministic test failpoints.
    fail_next_qos2_in_inserts: Arc<AtomicUsize>,
    fail_next_disconnects: Arc<AtomicUsize>,
    fail_next_orphan_recoveries: Arc<AtomicUsize>,
}

impl MqttStateStore {
    pub fn new(metadata: &BrokerMetadataStore) -> Self {
        Self {
            pool: metadata.pool().clone(),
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
                    expiry_secs, disconnected_at_ms, expires_at_ms \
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

    /// Atomically acquire/take over the session lease for `client_id`, purge stale child state
    /// when starting fresh, and upsert or clear the session's Will message in one SQL transaction.
    #[allow(clippy::too_many_arguments)]
    pub async fn acquire_session_lease(
        &self,
        client_id: &str,
        broker_id: i32,
        incarnation_id: u64,
        conn_id: u64,
        clean_start: bool,
        session_expiry_secs: u32,
        now_ms: u64,
        will: Option<&NewWill>,
    ) -> Result<LeaseAcquireOutcome, BrokerError> {
        let mut last_err: Option<BrokerError> = None;
        for attempt in 0..MAX_TXN_RETRIES {
            match self
                .try_acquire_session_lease(
                    client_id,
                    broker_id,
                    incarnation_id,
                    conn_id,
                    clean_start,
                    session_expiry_secs,
                    now_ms,
                    will,
                )
                .await
            {
                Ok(res) => return Ok(res),
                Err(e) if is_retryable_lease_error(&e) && attempt + 1 < MAX_TXN_RETRIES => {
                    last_err = Some(e);
                    let backoff_ms = 5u64 * (1u64 << attempt.min(3));
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("session lease retries exhausted for '{client_id}'"),
            }
            .build()
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn try_acquire_session_lease(
        &self,
        client_id: &str,
        broker_id: i32,
        incarnation_id: u64,
        conn_id: u64,
        clean_start: bool,
        session_expiry_secs: u32,
        now_ms: u64,
        will: Option<&NewWill>,
    ) -> Result<LeaseAcquireOutcome, BrokerError> {
        let cid = client_id.as_bytes();
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin acquire_session_lease txn",
        })?;

        let existing = sqlx::query(
            "SELECT session_epoch, broker_id, incarnation_id, conn_id, connected, \
                    expiry_secs, disconnected_at_ms, expires_at_ms \
             FROM broker_mqtt_session WHERE client_id = ? FOR UPDATE",
        )
        .bind(cid)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock broker_mqtt_session for lease acquire",
        })?;

        let (new_epoch, previous_live_owner, prev_disconnected_at, session_present) = match existing
        {
            Some(row) => {
                let old = decode_session_row(&row)?;
                let live_owner = old.connected.then_some((old.broker_id, old.session_epoch));
                let expired = !old.connected
                    && old.expiry_secs < u32::MAX
                    && old.disconnected_at_ms > 0
                    && now_ms.saturating_sub(old.disconnected_at_ms)
                        >= (old.expiry_secs as u64) * 1000;
                // MQTT 5.0 §3.1.4 / §3.2.2.2: If an existing live session had `expiry_secs == 0`,
                // closing its network connection during takeover terminates that session, so the
                // incoming connection with `clean_start = false` sees `session_present = false`.
                let present = !clean_start && !expired && old.expiry_secs > 0;
                let new_epoch = old.session_epoch + 1;

                sqlx::query(
                    "UPDATE broker_mqtt_session \
                         SET session_epoch = ?, broker_id = ?, incarnation_id = ?, conn_id = ?, \
                             connected = 1, expiry_secs = ?, disconnected_at_ms = 0, \
                             expires_at_ms = NULL \
                         WHERE client_id = ?",
                )
                .bind(new_epoch)
                .bind(broker_id)
                .bind(incarnation_id)
                .bind(conn_id)
                .bind(session_expiry_secs)
                .bind(cid)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "update broker_mqtt_session lease",
                })?;

                (new_epoch, live_owner, old.disconnected_at_ms, present)
            }
            None => {
                sqlx::query(
                    "INSERT INTO broker_mqtt_session \
                         (client_id, session_epoch, broker_id, incarnation_id, conn_id, \
                          connected, expiry_secs, disconnected_at_ms, expires_at_ms) \
                         VALUES (?, 1, ?, ?, ?, 1, ?, 0, NULL)",
                )
                .bind(cid)
                .bind(broker_id)
                .bind(incarnation_id)
                .bind(conn_id)
                .bind(session_expiry_secs)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "insert broker_mqtt_session lease",
                })?;

                (1, None, now_ms, false)
            }
        };

        if !session_present {
            for stmt in [
                "DELETE FROM broker_mqtt_subscription WHERE client_id = ?",
                "DELETE FROM broker_mqtt_cursor WHERE client_id = ?",
                "DELETE FROM broker_mqtt_filter_floor WHERE client_id = ?",
                "DELETE FROM broker_mqtt_inflight WHERE client_id = ?",
                "DELETE FROM broker_mqtt_qos2_in WHERE client_id = ?",
            ] {
                sqlx::query(stmt)
                    .bind(cid)
                    .execute(&mut *tx)
                    .await
                    .context(DatabaseSnafu {
                        message: "purge non-will session state",
                    })?;
            }
        }

        if let Some(w) = will {
            let metadata_blob = w.meta.encode();
            sqlx::query(
                "INSERT INTO broker_mqtt_will \
                 (client_id, session_epoch, delay_secs, message_expiry_secs, topic, \
                  metadata_blob, payload, fire_at_ms, published, \
                  retain_op_id, retain_publish_ms, retain_observed_rev) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, NULL, 0, NULL, NULL, NULL) \
                 ON DUPLICATE KEY UPDATE \
                 session_epoch = VALUES(session_epoch), \
                 delay_secs = VALUES(delay_secs), \
                 message_expiry_secs = VALUES(message_expiry_secs), \
                 topic = VALUES(topic), \
                 metadata_blob = VALUES(metadata_blob), \
                 payload = VALUES(payload), \
                 fire_at_ms = NULL, \
                 published = 0, \
                 retain_op_id = NULL, \
                 retain_publish_ms = NULL, \
                 retain_observed_rev = NULL",
            )
            .bind(cid)
            .bind(new_epoch)
            .bind(w.delay_secs)
            .bind(w.message_expiry_secs)
            .bind(w.topic.as_bytes())
            .bind(metadata_blob.as_ref())
            .bind(w.payload.as_ref())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "upsert broker_mqtt_will",
            })?;
        } else {
            sqlx::query("DELETE FROM broker_mqtt_will WHERE client_id = ?")
                .bind(cid)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "delete broker_mqtt_will",
                })?;
        }

        tx.commit().await.context(DatabaseSnafu {
            message: "commit acquire_session_lease txn",
        })?;

        Ok(LeaseAcquireOutcome {
            session_epoch: new_epoch,
            session_present,
            previous_live_owner,
            previous_disconnected_at_ms: prev_disconnected_at,
        })
    }

    /// Atomically mark a session disconnected (fenced by `session_epoch`), compute its expiry
    /// timestamp, and either discard (clean disconnect) or schedule (abrupt disconnect) its Will.
    ///
    /// Returns `Err` if retries exhaust on transient lock/DB errors (never collapsing failure
    /// into `DisconnectOutcome::EpochMismatch`, `MQTT-011`).
    pub async fn disconnect_session(
        &self,
        client_id: &str,
        session_epoch: u64,
        session_expiry_secs: u32,
        clean_disconnect: bool,
        now_ms: u64,
    ) -> Result<DisconnectOutcome, BrokerError> {
        if take_failpoint(&self.fail_next_disconnects) {
            return InternalSnafu {
                message: "injected disconnect_session failure",
            }
            .fail();
        }
        let mut last_err: Option<BrokerError> = None;
        for attempt in 0..MAX_TXN_RETRIES {
            match self
                .try_disconnect_session(
                    client_id,
                    session_epoch,
                    session_expiry_secs,
                    clean_disconnect,
                    now_ms,
                )
                .await
            {
                Ok(res) => return Ok(res),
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
                message: format!("disconnect_session retries exhausted for '{client_id}'"),
            }
            .build()
        }))
    }

    async fn try_disconnect_session(
        &self,
        client_id: &str,
        session_epoch: u64,
        session_expiry_secs: u32,
        clean_disconnect: bool,
        now_ms: u64,
    ) -> Result<DisconnectOutcome, BrokerError> {
        let cid = client_id.as_bytes();
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin disconnect_session txn",
        })?;

        if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
            let _ = tx.rollback().await;
            return Ok(DisconnectOutcome::EpochMismatch);
        }

        let mut fire_will_immediately = false;
        if clean_disconnect {
            sqlx::query("DELETE FROM broker_mqtt_will WHERE client_id = ?")
                .bind(cid)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "delete will on clean disconnect",
                })?;
        } else if let Some(wrow) = sqlx::query(
            "SELECT session_epoch, delay_secs FROM broker_mqtt_will \
             WHERE client_id = ? FOR UPDATE",
        )
        .bind(cid)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock will on abrupt disconnect",
        })? {
            let w_epoch: u64 = wrow.try_get("session_epoch").context(DatabaseSnafu {
                message: "decode will.session_epoch",
            })?;
            if w_epoch == session_epoch {
                let delay_secs: u32 = wrow.try_get("delay_secs").context(DatabaseSnafu {
                    message: "decode will.delay_secs",
                })?;
                let effective_delay = delay_secs.min(session_expiry_secs);
                let fire_at = if effective_delay == 0 {
                    // Grant a short retry lease to the immediate caller so `sweep_due_wills`
                    // does not race and double-publish while `cleanup_disconnect` is firing it.
                    now_ms.saturating_add(WILL_PUBLISH_LEASE_MS)
                } else {
                    now_ms.saturating_add((effective_delay as u64) * 1000)
                };
                sqlx::query(
                    "UPDATE broker_mqtt_will SET fire_at_ms = ? \
                     WHERE client_id = ? AND session_epoch = ?",
                )
                .bind(fire_at)
                .bind(cid)
                .bind(session_epoch)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "schedule will fire_at_ms",
                })?;
                fire_will_immediately = effective_delay == 0;
            }
        }

        let expires_at_ms = if fire_will_immediately && session_expiry_secs == 0 {
            Some(now_ms.saturating_add(WILL_PUBLISH_LEASE_MS))
        } else {
            compute_expires_at(now_ms, session_expiry_secs)
        };

        sqlx::query(
            "UPDATE broker_mqtt_session \
             SET connected = 0, expiry_secs = ?, disconnected_at_ms = ?, expires_at_ms = ? \
             WHERE client_id = ?",
        )
        .bind(session_expiry_secs)
        .bind(now_ms)
        .bind(expires_at_ms)
        .bind(cid)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "update broker_mqtt_session on disconnect",
        })?;

        tx.commit().await.context(DatabaseSnafu {
            message: "commit disconnect_session txn",
        })?;
        Ok(DisconnectOutcome::Updated {
            fire_will_immediately,
        })
    }

    /// List all `client_id`s currently marked `connected = 1` on `(broker_id, incarnation_id)`.
    pub async fn list_connected_sessions_by_broker(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<Vec<String>, BrokerError> {
        let rows = sqlx::query(
            "SELECT client_id FROM broker_mqtt_session \
             WHERE broker_id = ? AND incarnation_id = ? AND connected = 1",
        )
        .bind(broker_id)
        .bind(incarnation_id)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list connected sessions by dead broker",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.try_get("client_id").context(DatabaseSnafu {
                message: "decode client_id",
            })?;
            if let Ok(s) = String::from_utf8(bytes) {
                out.push(s);
            }
        }
        Ok(out)
    }

    /// Atomically transition an orphaned session owned by `(dead_broker_id, dead_incarnation)`
    /// to disconnected and schedule any matching Will message.
    ///
    /// Returns `Err` if retries exhaust on transient lock/DB errors (never collapsing failure
    /// into `Ok(None)`, `MQTT-011`).
    pub async fn recover_orphaned_session(
        &self,
        client_id: &str,
        dead_broker_id: i32,
        dead_incarnation: u64,
        now_ms: u64,
    ) -> Result<Option<OrphanRecoveryOutcome>, BrokerError> {
        if take_failpoint(&self.fail_next_orphan_recoveries) {
            return InternalSnafu {
                message: "injected recover_orphaned_session failure",
            }
            .fail();
        }
        let mut last_err: Option<BrokerError> = None;
        for attempt in 0..MAX_TXN_RETRIES {
            match self
                .try_recover_orphaned_session(client_id, dead_broker_id, dead_incarnation, now_ms)
                .await
            {
                Ok(res) => return Ok(res),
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
                message: format!("recover_orphaned_session retries exhausted for '{client_id}'"),
            }
            .build()
        }))
    }

    async fn try_recover_orphaned_session(
        &self,
        client_id: &str,
        dead_broker_id: i32,
        dead_incarnation: u64,
        now_ms: u64,
    ) -> Result<Option<OrphanRecoveryOutcome>, BrokerError> {
        let cid = client_id.as_bytes();
        let mut tx = self.pool.begin().await.context(DatabaseSnafu {
            message: "begin recover_orphaned_session txn",
        })?;

        let row = sqlx::query(
            "SELECT session_epoch, broker_id, incarnation_id, connected, expiry_secs \
             FROM broker_mqtt_session WHERE client_id = ? FOR UPDATE",
        )
        .bind(cid)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock orphaned broker_mqtt_session",
        })?;

        let Some(row) = row else {
            let _ = tx.rollback().await;
            return Ok(None);
        };
        let session_epoch: u64 = row.try_get("session_epoch").context(DatabaseSnafu {
            message: "decode session_epoch",
        })?;
        let broker_id: i32 = row.try_get("broker_id").context(DatabaseSnafu {
            message: "decode broker_id",
        })?;
        let incarnation_id: u64 = row.try_get("incarnation_id").context(DatabaseSnafu {
            message: "decode incarnation_id",
        })?;
        let connected: i8 = row.try_get("connected").context(DatabaseSnafu {
            message: "decode connected",
        })?;
        let expiry_secs: u32 = row.try_get("expiry_secs").context(DatabaseSnafu {
            message: "decode expiry_secs",
        })?;

        if connected == 0 || broker_id != dead_broker_id || incarnation_id != dead_incarnation {
            let _ = tx.rollback().await;
            return Ok(None);
        }

        let mut fire_will_immediately = false;
        if let Some(wrow) = sqlx::query(
            "SELECT session_epoch, delay_secs FROM broker_mqtt_will \
             WHERE client_id = ? FOR UPDATE",
        )
        .bind(cid)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock will during orphan recovery",
        })? {
            let w_epoch: u64 = wrow.try_get("session_epoch").context(DatabaseSnafu {
                message: "decode will.session_epoch",
            })?;
            if w_epoch == session_epoch {
                let delay_secs: u32 = wrow.try_get("delay_secs").context(DatabaseSnafu {
                    message: "decode will.delay_secs",
                })?;
                let effective_delay = delay_secs.min(expiry_secs);
                let fire_at = if effective_delay == 0 {
                    now_ms.saturating_add(WILL_PUBLISH_LEASE_MS)
                } else {
                    now_ms.saturating_add((effective_delay as u64) * 1000)
                };
                sqlx::query(
                    "UPDATE broker_mqtt_will SET fire_at_ms = ? \
                     WHERE client_id = ? AND session_epoch = ?",
                )
                .bind(fire_at)
                .bind(cid)
                .bind(session_epoch)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "schedule will fire_at_ms for orphaned session",
                })?;
                fire_will_immediately = effective_delay == 0;
            }
        }

        let expires_at_ms = if fire_will_immediately && expiry_secs == 0 {
            Some(now_ms.saturating_add(WILL_PUBLISH_LEASE_MS))
        } else {
            compute_expires_at(now_ms, expiry_secs)
        };
        sqlx::query(
            "UPDATE broker_mqtt_session \
             SET connected = 0, disconnected_at_ms = ?, expires_at_ms = ? \
             WHERE client_id = ?",
        )
        .bind(now_ms)
        .bind(expires_at_ms)
        .bind(cid)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "mark orphaned session disconnected",
        })?;

        tx.commit().await.context(DatabaseSnafu {
            message: "commit recover_orphaned_session txn",
        })?;
        Ok(Some(OrphanRecoveryOutcome {
            session_epoch,
            fire_will_immediately,
        }))
    }

    /// List up to `limit` disconnected sessions whose `expires_at_ms <= now_ms`.
    pub async fn list_expired_sessions(
        &self,
        now_ms: u64,
        limit: u32,
    ) -> Result<Vec<(String, u64)>, BrokerError> {
        let rows = sqlx::query(
            "SELECT client_id, session_epoch FROM broker_mqtt_session \
             WHERE connected = 0 AND expires_at_ms IS NOT NULL AND expires_at_ms <= ? \
             ORDER BY expires_at_ms ASC LIMIT ?",
        )
        .bind(now_ms)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list expired broker_mqtt_session rows",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.try_get("client_id").context(DatabaseSnafu {
                message: "decode client_id",
            })?;
            let epoch: u64 = row.try_get("session_epoch").context(DatabaseSnafu {
                message: "decode session_epoch",
            })?;
            if let Ok(cid) = String::from_utf8(bytes) {
                out.push((cid, epoch));
            }
        }
        Ok(out)
    }

    /// Delete a disconnected session row (cascading to all child tables via `ON DELETE CASCADE`),
    /// fenced by `(session_epoch, connected = 0)` so a racing reconnect is never wiped.
    pub async fn delete_disconnected_session_if_epoch(
        &self,
        client_id: &str,
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        let res = sqlx::query(
            "DELETE FROM broker_mqtt_session \
             WHERE client_id = ? AND session_epoch = ? AND connected = 0",
        )
        .bind(client_id.as_bytes())
        .bind(expected_epoch)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "delete expired broker_mqtt_session",
        })?;
        Ok(res.rows_affected() > 0)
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
                let _ = tx.rollback().await;
                return Ok(false);
            }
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
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "upsert broker_mqtt_cursor",
                })?;
            }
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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
            if !verify_session_epoch_locked(&mut tx, cid, session_epoch).await? {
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

    // -------------------------------------------------------------------------
    // Wills
    // -------------------------------------------------------------------------

    pub async fn load_will(&self, client_id: &str) -> Result<Option<StoredWill>, BrokerError> {
        let row = sqlx::query(
            "SELECT session_epoch, delay_secs, message_expiry_secs, topic, metadata_blob, \
                    payload, fire_at_ms, published, \
                    retain_op_id, retain_publish_ms, retain_observed_rev \
             FROM broker_mqtt_will WHERE client_id = ?",
        )
        .bind(client_id.as_bytes())
        .fetch_optional(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "load broker_mqtt_will",
        })?;
        let Some(r) = row else {
            return Ok(None);
        };
        let session_epoch: u64 = r.try_get("session_epoch").context(DatabaseSnafu {
            message: "decode will.session_epoch",
        })?;
        let delay_secs: u32 = r.try_get("delay_secs").context(DatabaseSnafu {
            message: "decode will.delay_secs",
        })?;
        let message_expiry_secs: Option<u32> =
            r.try_get("message_expiry_secs").context(DatabaseSnafu {
                message: "decode will.message_expiry_secs",
            })?;
        let topic_bytes: Vec<u8> = r.try_get("topic").context(DatabaseSnafu {
            message: "decode will.topic",
        })?;
        let Ok(topic) = String::from_utf8(topic_bytes) else {
            return Ok(None);
        };
        let metadata_blob: Vec<u8> = r.try_get("metadata_blob").context(DatabaseSnafu {
            message: "decode will.metadata_blob",
        })?;
        let Some(meta) = MqttRecordMetadata::decode(&metadata_blob) else {
            return Ok(None);
        };
        let payload: Vec<u8> = r.try_get("payload").context(DatabaseSnafu {
            message: "decode will.payload",
        })?;
        let fire_at_ms: Option<u64> = r.try_get("fire_at_ms").context(DatabaseSnafu {
            message: "decode will.fire_at_ms",
        })?;
        let published: i8 = r.try_get("published").context(DatabaseSnafu {
            message: "decode will.published",
        })?;
        let retain_op_id: Option<Vec<u8>> = r.try_get("retain_op_id").context(DatabaseSnafu {
            message: "decode will.retain_op_id",
        })?;
        let retain_publish_ms: Option<u64> =
            r.try_get("retain_publish_ms").context(DatabaseSnafu {
                message: "decode will.retain_publish_ms",
            })?;
        let retain_observed_rev: Option<u64> =
            r.try_get("retain_observed_rev").context(DatabaseSnafu {
                message: "decode will.retain_observed_rev",
            })?;
        let retain_intent = decode_retain_intent(
            retain_op_id.as_deref(),
            retain_publish_ms,
            retain_observed_rev,
        );
        Ok(Some(StoredWill {
            client_id: client_id.to_string(),
            session_epoch,
            delay_secs,
            message_expiry_secs,
            topic,
            meta,
            payload: Bytes::from(payload),
            fire_at_ms,
            published: published != 0,
            retain_intent,
        }))
    }

    /// Persist a durable [`RetainedIntent`] onto a scheduled Will fenced by `session_epoch`.
    /// When `overwrite` is `false`, only sets the intent if `retain_op_id IS NULL`.
    pub async fn persist_will_retain_intent(
        &self,
        client_id: &str,
        expected_epoch: u64,
        intent: RetainedIntent,
        overwrite: bool,
    ) -> Result<bool, BrokerError> {
        let sql = if overwrite {
            "UPDATE broker_mqtt_will \
             SET retain_op_id = ?, retain_publish_ms = ?, retain_observed_rev = ? \
             WHERE client_id = ? AND session_epoch = ?"
        } else {
            "UPDATE broker_mqtt_will \
             SET retain_op_id = ?, retain_publish_ms = ?, retain_observed_rev = ? \
             WHERE client_id = ? AND session_epoch = ? AND retain_op_id IS NULL"
        };
        let res = sqlx::query(sql)
            .bind(intent.op_id.as_bytes().as_slice())
            .bind(intent.timestamp_ms)
            .bind(intent.observed_rev)
            .bind(client_id.as_bytes())
            .bind(expected_epoch)
            .execute(&self.pool)
            .await
            .context(DatabaseSnafu {
                message: "persist broker_mqtt_will retain intent",
            })?;
        Ok(res.rows_affected() > 0)
    }

    /// Mark a Will's stream publication complete so retries only reconcile its retained KV step.
    pub async fn mark_will_published(
        &self,
        client_id: &str,
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        let res = sqlx::query(
            "UPDATE broker_mqtt_will SET published = 1 \
             WHERE client_id = ? AND session_epoch = ?",
        )
        .bind(client_id.as_bytes())
        .bind(expected_epoch)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "mark broker_mqtt_will published",
        })?;
        Ok(res.rows_affected() > 0)
    }

    /// Delete `broker_mqtt_will` ONLY if `session_epoch` matches `expected_epoch`.
    pub async fn delete_will_if_epoch(
        &self,
        client_id: &str,
        expected_epoch: u64,
    ) -> Result<bool, BrokerError> {
        let res =
            sqlx::query("DELETE FROM broker_mqtt_will WHERE client_id = ? AND session_epoch = ?")
                .bind(client_id.as_bytes())
                .bind(expected_epoch)
                .execute(&self.pool)
                .await
                .context(DatabaseSnafu {
                    message: "delete broker_mqtt_will fenced by epoch",
                })?;
        Ok(res.rows_affected() > 0)
    }

    /// Atomically claim a due Will by advancing its `fire_at_ms` retry lease so concurrent
    /// controller sweepers do not double-publish the same Will.
    pub async fn claim_due_will(
        &self,
        client_id: &str,
        expected_epoch: u64,
        now_ms: u64,
        lease_ms: u64,
    ) -> Result<bool, BrokerError> {
        let next_retry = now_ms.saturating_add(lease_ms);
        let res = sqlx::query(
            "UPDATE broker_mqtt_will SET fire_at_ms = ? \
             WHERE client_id = ? AND session_epoch = ? \
               AND fire_at_ms IS NOT NULL AND fire_at_ms <= ?",
        )
        .bind(next_retry)
        .bind(client_id.as_bytes())
        .bind(expected_epoch)
        .bind(now_ms)
        .execute(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "claim due broker_mqtt_will lease",
        })?;
        Ok(res.rows_affected() > 0)
    }

    /// List up to `limit` scheduled Wills whose `fire_at_ms <= now_ms`.
    pub async fn list_due_wills(
        &self,
        now_ms: u64,
        limit: u32,
    ) -> Result<Vec<(String, u64)>, BrokerError> {
        let rows = sqlx::query(
            "SELECT client_id, session_epoch FROM broker_mqtt_will \
             WHERE fire_at_ms IS NOT NULL AND fire_at_ms <= ? \
             ORDER BY fire_at_ms ASC LIMIT ?",
        )
        .bind(now_ms)
        .bind(limit)
        .fetch_all(&self.pool)
        .await
        .context(DatabaseSnafu {
            message: "list due broker_mqtt_will rows",
        })?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let bytes: Vec<u8> = row.try_get("client_id").context(DatabaseSnafu {
                message: "decode will.client_id",
            })?;
            let epoch: u64 = row.try_get("session_epoch").context(DatabaseSnafu {
                message: "decode will.session_epoch",
            })?;
            if let Ok(cid) = String::from_utf8(bytes) {
                out.push((cid, epoch));
            }
        }
        Ok(out)
    }
}

/// Lock the parent `broker_mqtt_session` row (`FOR UPDATE`) and verify `session_epoch` matches.
/// Because every lease transition also locks `broker_mqtt_session` first, locking it here
/// establishes a strict parent-then-child lock order across all transactions.
async fn verify_session_epoch_locked(
    tx: &mut Transaction<'_, MySql>,
    client_id: &[u8],
    expected_epoch: u64,
) -> Result<bool, BrokerError> {
    let row =
        sqlx::query("SELECT session_epoch FROM broker_mqtt_session WHERE client_id = ? FOR UPDATE")
            .bind(client_id)
            .fetch_optional(&mut **tx)
            .await
            .context(DatabaseSnafu {
                message: "lock broker_mqtt_session for epoch fence",
            })?;
    let Some(row) = row else {
        return Ok(false);
    };
    let current_epoch: u64 = row.try_get("session_epoch").context(DatabaseSnafu {
        message: "decode session_epoch",
    })?;
    Ok(current_epoch == expected_epoch)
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

fn compute_expires_at(now_ms: u64, expiry_secs: u32) -> Option<u64> {
    if expiry_secs == u32::MAX {
        None
    } else {
        Some(now_ms.saturating_add((expiry_secs as u64) * 1000))
    }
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
    Ok(SessionLease {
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

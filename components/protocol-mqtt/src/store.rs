//! MQTT session, child-state, Will discovery, and fenced shared-cursor facade (`MqttStateStore`).
//!
//! Per-ClientID session state (`SessionRoot`, `WillDecision`, `PurgeMarker`, subscriptions,
//! cursors, filter floors, outbound QoS 1/2 inflight, inbound QoS 2 markers) lives exclusively
//! in `broker-kv` (`NS_SESSION = 4` via [`SessionStore`]) with zero SQL hot-path queries.
//! SQL (`BrokerMetadataStore`) holds only monotonically revision-fenced discovery indexes
//! (`broker_mqtt_session_index`, `broker_mqtt_will_work`, `broker_mqtt_purge_work`) and
//! deferred `broker_mqtt_share_cursor` (protected by a two-layer KV + SQL `FOR UPDATE` fence).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use broker_core::cluster::BROKER_STATE_ALIVE;
use broker_core::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use broker_core::metadata::{BrokerMetadataStore, is_retryable_mysql_lock_error};
use broker_core::metrics::BrokerMetrics;
use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use snafu::ResultExt;
use sqlx::{MySqlPool, Row};
use uuid::Uuid;

use crate::retained::RetainedIntent;
use crate::session_store::SessionStore;

const MAX_TXN_RETRIES: usize = 8;

mod decisions;
mod sessions;
pub(crate) use decisions::CloseDecision;
pub(crate) use sessions::SocketId;
pub use sessions::{DisconnectOutcome, LeaseAcquireOutcome, OrphanRecoveryOutcome, PendingClose};

/// Maximum UTF-8 byte length for MQTT `client_id`.
pub const MAX_CLIENT_ID_BYTES: usize = 255;
/// Maximum UTF-8 byte length for MQTT topics and filters.
pub const MAX_TOPIC_BYTES: usize = 512;
/// Maximum UTF-8 byte length for `$share/{group}` names.
pub const MAX_SHARE_GROUP_BYTES: usize = 255;

/// Authoritative session ownership & epoch/revision-fencing lease stored in KV `NS_SESSION = 4`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionLease {
    pub generation: Uuid,
    pub root_revision: u64,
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

/// Durable subscription record stored in KV `NS_SESSION = 4`.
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

/// Outbound unacked QoS 1/2 packet record stored in KV `NS_SESSION = 4`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InflightOut {
    pub step: InflightStep,
    pub qos: u8,
    pub retain: bool,
    pub stream_id: Option<StreamId>,
    pub offset: u64,
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub sub_ids: Vec<u32>,
    pub payload: Bytes,
}

/// Durable progress stage for an inbound QoS 2 exchange in KV `NS_SESSION = 4`.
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

/// Inbound QoS 2 deduplication & durable retained-intent marker stored in KV `NS_SESSION = 4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InflightIn {
    pub stream_id: StreamId,
    pub offset: u64,
    pub session_epoch: u64,
    pub stage: Qos2Stage,
    pub retain_intent: Option<RetainedIntent>,
}

/// Outcome of atomic revision-fenced QoS 2 inbound reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2ReserveOutcome {
    /// Fresh marker inserted at `Qos2Stage::Reserved`; caller owns this `packet_id`.
    Reserved,
    /// Marker already exists; caller inspects `stage` & `retain_intent`
    /// to resume an incomplete retained update or ACK a completed exchange without re-appending.
    AlreadyExists(InflightIn),
    /// Session lease was superseded by a newer KV revision; caller must abort.
    EpochMismatch,
}

/// Outcome of revision-fenced QoS 2 inbound marker deletion (`PUBREL` / rollback).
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

/// Shared MQTT state store composing KV [`SessionStore`] (authoritative sessions & child state)
/// and SQL [`MySqlPool`] (discovery indexes & deferred `broker_mqtt_share_cursor`).
#[derive(Clone)]
pub struct MqttStateStore {
    pool: MySqlPool,
    sessions: Arc<SessionStore>,
    metrics: Option<Arc<BrokerMetrics>>,
    pub(crate) socket: Option<SocketId>,
    /// Deterministic test failpoints.
    fail_next_qos2_in_inserts: Arc<AtomicUsize>,
    fail_next_disconnects: Arc<AtomicUsize>,
    fail_next_orphan_recoveries: Arc<AtomicUsize>,
}

impl MqttStateStore {
    pub fn new(metadata: &BrokerMetadataStore, sessions: Arc<SessionStore>) -> Self {
        Self {
            pool: metadata.pool().clone(),
            sessions,
            metrics: None,
            socket: None,
            fail_next_qos2_in_inserts: Arc::new(AtomicUsize::new(0)),
            fail_next_disconnects: Arc::new(AtomicUsize::new(0)),
            fail_next_orphan_recoveries: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_metrics(mut self, metrics: Arc<BrokerMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    pub fn session_store(&self) -> &Arc<SessionStore> {
        &self.sessions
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
    // Generation-scoped Subscriptions, Cursors, & Filter Floors (zero SQL)
    // -------------------------------------------------------------------------

    pub async fn list_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(String, DurableSub)>, BrokerError> {
        self.sessions
            .list_subscriptions(client_id, generation)
            .await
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
        let ok = self
            .sessions
            .persist_subscribe_batch(
                client_id,
                generation,
                lease_rev,
                subs,
                cursors,
                filter_floors,
                now_ms,
            )
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn delete_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        filters: &[String],
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .delete_subscriptions(client_id, generation, lease_rev, filters)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn list_cursors(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<HashMap<StreamId, u64>, BrokerError> {
        self.sessions.list_cursors(client_id, generation).await
    }

    pub async fn has_cursor(
        &self,
        client_id: &str,
        generation: Uuid,
        stream_id: StreamId,
    ) -> Result<bool, BrokerError> {
        self.sessions
            .has_cursor(client_id, generation, stream_id)
            .await
    }

    /// Convenience lookup for callers/tests inspecting the current active session's cursor.
    pub async fn has_cursor_for_client(
        &self,
        client_id: &str,
        stream_id: StreamId,
    ) -> Result<bool, BrokerError> {
        let Some(lease) = self.load_session(client_id).await? else {
            return Ok(false);
        };
        self.has_cursor(client_id, lease.generation, stream_id)
            .await
    }

    pub async fn upsert_cursors_monotonic(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        updates: &[(StreamId, u64)],
        now_ms: u64,
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .upsert_cursors_monotonic(client_id, generation, lease_rev, updates, now_ms)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn get_filter_floor(
        &self,
        client_id: &str,
        generation: Uuid,
        topic_filter: &str,
        stream_id: StreamId,
    ) -> Result<Option<u64>, BrokerError> {
        self.sessions
            .get_filter_floor(client_id, generation, topic_filter, stream_id)
            .await
    }

    // -------------------------------------------------------------------------
    // Deferred Shared-Subscription Cursors (SQL with 2-layer stale-writer fence, §11)
    // -------------------------------------------------------------------------

    /// Two-layer stale-writer fenced shared-subscription cursor advance (deferred to M6b):
    /// 1. Layer 1 (KV): verifies `NS_SESSION` `b"s"` matches `(lease_rev, generation, session_epoch, connected)`.
    /// 2. Layer 2 (SQL): locks `broker_mqtt_session_index FOR UPDATE` inside the same SQL transaction
    ///    and verifies `(kv_revision, generation, session_epoch, socket, connected = 1)` plus live `broker_node`.
    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_share_cursor(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        session_epoch: u64,
        share_group: &str,
        filter: &str,
        stream_id: StreamId,
        ack_offset: u64,
        updated_at_ms: u64,
    ) -> Result<bool, BrokerError> {
        // Layer 1: authoritative KV check.
        let kv_ok = match self.load_session(client_id).await? {
            Some(cur) => {
                cur.connected
                    && cur.root_revision == lease_rev
                    && cur.generation == generation
                    && cur.session_epoch == session_epoch
                    && self.socket.is_none_or(|s| cur.socket() == s)
            }
            None => false,
        };
        if !kv_ok {
            if let Some(m) = &self.metrics {
                m.mqtt_session_share_cursor_fence_rejects_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(false);
        }

        // Layer 2: transactional SQL fence on `broker_mqtt_session_index FOR UPDATE`.
        let committed = retry_lock_txn(client_id, "upsert_share_cursor", || async {
            let cid = client_id.as_bytes();
            let mut tx = self.pool.begin().await.context(DatabaseSnafu {
                message: "begin upsert_share_cursor txn",
            })?;
            let row = sqlx::query(
                "SELECT kv_revision, generation, session_epoch, broker_id, incarnation_id, \
                        conn_id, connected \
                 FROM broker_mqtt_session_index WHERE client_id = ? FOR UPDATE",
            )
            .bind(cid)
            .fetch_optional(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "lock broker_mqtt_session_index for share cursor fence",
            })?;

            let Some(row) = row else {
                let _ = tx.rollback().await;
                return Ok(false);
            };
            let idx_rev: u64 = row.try_get("kv_revision").context(DatabaseSnafu {
                message: "decode session index kv_revision",
            })?;
            let idx_gen_raw: Vec<u8> = row.try_get("generation").context(DatabaseSnafu {
                message: "decode session index generation",
            })?;
            let idx_epoch: u64 = row.try_get("session_epoch").context(DatabaseSnafu {
                message: "decode session index session_epoch",
            })?;
            let idx_broker: i32 = row.try_get("broker_id").context(DatabaseSnafu {
                message: "decode session index broker_id",
            })?;
            let idx_inc: u64 = row.try_get("incarnation_id").context(DatabaseSnafu {
                message: "decode session index incarnation_id",
            })?;
            let idx_conn: u64 = row.try_get("conn_id").context(DatabaseSnafu {
                message: "decode session index conn_id",
            })?;
            let idx_connected: i8 = row.try_get("connected").context(DatabaseSnafu {
                message: "decode session index connected",
            })?;

            let matches_socket = self.socket.is_none_or(|s| {
                s.broker_id == idx_broker && s.incarnation_id == idx_inc && s.conn_id == idx_conn
            });
            if idx_connected == 0
                || idx_rev != lease_rev
                || idx_gen_raw.as_slice() != generation.as_bytes()
                || idx_epoch != session_epoch
                || !matches_socket
            {
                let _ = tx.rollback().await;
                return Ok(false);
            }

            if let Some(sock) = self.socket {
                let live: Option<(u64, u8)> = sqlx::query_as(
                    "SELECT incarnation_id, state FROM broker_node WHERE broker_id = ?",
                )
                .bind(sock.broker_id)
                .fetch_optional(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "verify broker_node for share cursor fence",
                })?;
                if live != Some((sock.incarnation_id, BROKER_STATE_ALIVE)) {
                    let _ = tx.rollback().await;
                    return Ok(false);
                }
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
        .await?;

        if !committed && let Some(m) = &self.metrics {
            m.mqtt_session_share_cursor_fence_rejects_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(committed)
    }

    // -------------------------------------------------------------------------
    // Outbound Inflight & Inbound QoS 2 Dedup (KV NS_SESSION, zero SQL)
    // -------------------------------------------------------------------------

    pub async fn list_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(u16, InflightOut)>, BrokerError> {
        self.sessions.list_inflight_out(client_id, generation).await
    }

    pub async fn upsert_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        inf: &InflightOut,
    ) -> Result<bool, BrokerError> {
        let (ok, chunks) = self
            .sessions
            .upsert_inflight_out(client_id, generation, lease_rev, packet_id, inf)
            .await?;
        if chunks > 0
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_inflight_chunks_written_total
                .fetch_add(chunks, Ordering::Relaxed);
        }
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn delete_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .delete_inflight_out(client_id, generation, lease_rev, packet_id)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn get_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        packet_id: u16,
    ) -> Result<Option<InflightIn>, BrokerError> {
        Ok(self
            .sessions
            .get_qos2_in(client_id, generation, packet_id)
            .await?
            .map(|(m, _)| m))
    }

    pub async fn reserve_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        session_epoch: u64,
        packet_id: u16,
    ) -> Result<Qos2ReserveOutcome, BrokerError> {
        if take_failpoint(&self.fail_next_qos2_in_inserts) {
            return InternalSnafu {
                message: "injected reserve_qos2_in failure",
            }
            .fail();
        }
        let out = self
            .sessions
            .reserve_qos2_in(client_id, generation, lease_rev, session_epoch, packet_id)
            .await?;
        if out == Qos2ReserveOutcome::EpochMismatch
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(out)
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
        let ok = self
            .sessions
            .commit_qos2_in(
                client_id,
                generation,
                lease_rev,
                session_epoch,
                packet_id,
                stream_id,
                offset,
                stage,
                retain_intent,
            )
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn complete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .complete_qos2_in(client_id, generation, lease_rev, packet_id)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn update_qos2_retain_intent(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        retain_intent: RetainedIntent,
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .update_qos2_retain_intent(client_id, generation, lease_rev, packet_id, retain_intent)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn delete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
    ) -> Result<Qos2DeleteOutcome, BrokerError> {
        let out = self
            .sessions
            .delete_qos2_in(client_id, generation, lease_rev, packet_id)
            .await?;
        if out == Qos2DeleteOutcome::EpochMismatch
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(out)
    }
}

fn take_failpoint(counter: &AtomicUsize) -> bool {
    let mut cur = counter.load(Ordering::Acquire);
    while cur > 0 {
        match counter.compare_exchange_weak(cur, cur - 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(next) => cur = next,
        }
    }
    false
}

/// Retry a bounded number of times on transient MySQL lock-wait timeout (1205) / deadlock (1213).
async fn retry_lock_txn<T, F, Fut>(
    client_id: &str,
    op_name: &str,
    mut f: F,
) -> Result<T, BrokerError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, BrokerError>>,
{
    for attempt in 0..MAX_TXN_RETRIES {
        match f().await {
            Ok(v) => return Ok(v),
            Err(ref err) if is_retryable_mysql_lock_error(err) && attempt + 1 < MAX_TXN_RETRIES => {
                let backoff_ms = 5u64 << attempt.min(3);
                log::debug!(
                    "retrying MQTT {op_name} for '{client_id}' after transient MySQL lock error (attempt {}): {err}",
                    attempt + 1
                );
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!("loop always returns on last attempt")
}

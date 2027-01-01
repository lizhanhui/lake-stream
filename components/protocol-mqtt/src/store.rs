//! Pure `partition-client` MQTT state facade (`MqttStateStore`) with ZERO direct SQL / MySQL dependency.
//!
//! - `NS_SESSION = 4` ([`SessionStore`]): authoritative per-ClientID session root, Will decisions,
//!   generation purge tombstones, subscriptions, cursors, filter floors, outbound QoS 1/2 inflight
//!   (inline & chunked), and 3-stage inbound QoS 2 markers.
//! - `NS_SHARE_CURSOR = 5` ([`IndexStore`]): shared-subscription cursors (`$share/{group}/{filter}`).
//! - `NS_INDEX = 6` ([`IndexStore`]): monotonically revision-fenced, self-healing KV discovery &
//!   wake queues (connected owners, session expiry, Will work, and generation purge queues).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use broker_core::cluster::BrokerRegistry;
use broker_core::errors::{BrokerError, InternalSnafu};
use broker_core::metrics::BrokerMetrics;
use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use uuid::Uuid;

use crate::index_store::IndexStore;
use crate::retained::RetainedIntent;
use crate::session_store::SessionStore;

const MAX_TXN_RETRIES: usize = 8;

mod decisions;
mod sessions;
pub(crate) use decisions::CloseDecision;
pub(crate) use sessions::SocketId;
pub use sessions::{DisconnectOutcome, LeaseAcquireOutcome, OrphanRecoveryOutcome, PendingClose};

/// Parameters for acquiring or taking over an MQTT session lease.
#[derive(Debug, Clone, Copy)]
pub struct SessionLeaseRequest<'a> {
    pub client_id: &'a str,
    pub broker_id: i32,
    pub incarnation_id: u64,
    pub conn_id: u64,
    pub clean_start: bool,
    pub session_expiry_secs: u32,
    pub staged_will_id: Option<Uuid>,
}

/// Fenced batch of subscription, cursor, and filter-floor mutations for `SUBSCRIBE`.
#[derive(Debug, Clone, Copy)]
pub struct SubscribeBatch<'a> {
    pub subs: &'a [(String, DurableSub)],
    pub cursors: &'a [(StreamId, u64)],
    pub filter_floors: &'a [(String, StreamId, u64)],
    pub now_ms: u64,
}

/// Parameters for committing an inbound QoS 2 deduplication / retained-intent marker.
#[derive(Debug, Clone, Copy)]
pub struct Qos2InCommit {
    pub session_epoch: u64,
    pub packet_id: u16,
    pub stream_id: StreamId,
    pub offset: u64,
    pub stage: Qos2Stage,
    pub retain_intent: Option<RetainedIntent>,
}

/// Fenced update advancing a shared-subscription cursor (`$share/{group}/{filter}`).
#[derive(Debug, Clone, Copy)]
pub struct ShareCursorUpdate<'a> {
    pub session_epoch: u64,
    pub share_group: &'a str,
    pub filter: &'a str,
    pub stream_id: StreamId,
    pub ack_offset: u64,
    pub updated_at_ms: u64,
}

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

/// Durable LakeStream payload reference for large outbound `InflightOut` records so
/// payloads already durable in LakeStream are not duplicated into `NS_SESSION`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InflightRecordRef {
    pub stream_id: StreamId,
    pub offset: u64,
    pub payload_len: u32,
}

/// Restored outbound inflight row returned by `list_inflight_out`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredInflightOut {
    pub packet_id: u16,
    pub inflight: InflightOut,
    pub chunk_count: u32,
    pub record_ref: Option<InflightRecordRef>,
}

/// Fenced write descriptor for one outbound QoS 1/2 `InflightOut` row.
#[derive(Debug, Clone, Copy)]
pub struct InflightOutWrite<'a> {
    pub packet_id: u16,
    pub inflight: &'a InflightOut,
    pub record_ref: Option<InflightRecordRef>,
    pub known_chunks: Option<u32>,
}

/// Durable progress stage for an inbound QoS 2 exchange in KV `NS_SESSION = 4`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Qos2Stage {
    Reserved = 0,
    Published = 1,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2ReserveOutcome {
    Reserved(u64),
    AlreadyExists(InflightIn, u64),
    EpochMismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2UpdateOutcome {
    Updated(u64),
    NotFoundLive,
    EpochMismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2DeleteOutcome {
    Deleted,
    NotFound,
    EpochMismatch,
}

/// Batched inbound QoS 2 mutations applied atomically under one `Check(b"s", lease_rev)`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Qos2InBatch<'a> {
    pub session_epoch: u64,
    pub deletes: &'a [(u16, u64)],
    pub reserves: &'a [u16],
    pub commits: &'a [Qos2InCommit],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Qos2BatchOutcome {
    Committed(u64),
    EpochMismatch,
    ConditionConflict,
}

/// Immutable Will input staged before [`MqttStateStore::acquire_session_lease`].
#[derive(Debug, Clone)]
pub struct NewWill {
    pub delay_secs: u32,
    pub message_expiry_secs: Option<u32>,
    pub topic: String,
    pub metadata: MqttRecordMetadata,
    pub payload: Bytes,
}

/// Pure KV MQTT state store (`NS_SESSION = 4`, `NS_SHARE_CURSOR = 5`, `NS_INDEX = 6`) with
/// optional [`BrokerRegistry`] handle for cluster clock / confirmed-death / liveness checks.
#[derive(Clone)]
pub struct MqttStateStore {
    sessions: Arc<SessionStore>,
    indexes: Arc<IndexStore>,
    registry: Option<Arc<BrokerRegistry>>,
    metrics: Option<Arc<BrokerMetrics>>,
    pub(crate) socket: Option<SocketId>,
    fail_next_qos2_in_inserts: Arc<AtomicUsize>,
    fail_next_disconnects: Arc<AtomicUsize>,
    fail_next_orphan_recoveries: Arc<AtomicUsize>,
}

impl MqttStateStore {
    pub fn new(sessions: Arc<SessionStore>, indexes: Arc<IndexStore>) -> Self {
        Self {
            sessions,
            indexes,
            registry: None,
            metrics: None,
            socket: None,
            fail_next_qos2_in_inserts: Arc::new(AtomicUsize::new(0)),
            fail_next_disconnects: Arc::new(AtomicUsize::new(0)),
            fail_next_orphan_recoveries: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_registry(mut self, registry: Arc<BrokerRegistry>) -> Self {
        self.registry = Some(registry);
        self
    }

    pub fn with_metrics(mut self, metrics: Arc<BrokerMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn session_store(&self) -> &Arc<SessionStore> {
        &self.sessions
    }

    pub fn index_store(&self) -> &Arc<IndexStore> {
        &self.indexes
    }

    pub fn arm_fail_qos2_in_inserts(&self, count: usize) {
        self.fail_next_qos2_in_inserts
            .store(count, Ordering::Relaxed);
    }

    pub fn arm_fail_disconnects(&self, count: usize) {
        self.fail_next_disconnects.store(count, Ordering::Relaxed);
    }

    pub fn arm_fail_orphan_recoveries(&self, count: usize) {
        self.fail_next_orphan_recoveries
            .store(count, Ordering::Relaxed);
    }

    pub async fn list_subscriptions(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(String, DurableSub)>, BrokerError> {
        self.sessions
            .list_subscriptions(client_id, generation)
            .await
    }

    pub async fn persist_subscribe_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        batch: &SubscribeBatch<'_>,
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .persist_subscribe_batch(client_id, generation, lease_rev, batch)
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
    // M6b: Shared-Subscription Cursors (`NS_SHARE_CURSOR = 5`, zero SQL)
    // -------------------------------------------------------------------------

    pub async fn get_share_cursor(
        &self,
        share_group: &str,
        filter: &str,
        stream_id: StreamId,
    ) -> Result<Option<u64>, BrokerError> {
        self.indexes
            .get_share_cursor(share_group, filter, stream_id)
            .await
    }

    pub async fn upsert_share_cursor(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        update: &ShareCursorUpdate<'_>,
    ) -> Result<bool, BrokerError> {
        let ShareCursorUpdate {
            session_epoch,
            share_group,
            filter,
            stream_id,
            ack_offset,
            updated_at_ms,
        } = *update;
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
        if let (Some(sock), Some(reg)) = (self.socket, &self.registry)
            && !reg
                .is_incarnation_alive(sock.broker_id, sock.incarnation_id)
                .await?
        {
            if let Some(m) = &self.metrics {
                m.mqtt_session_share_cursor_fence_rejects_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(false);
        }
        self.indexes
            .upsert_share_cursor_monotonic(
                share_group,
                filter,
                stream_id,
                ack_offset,
                updated_at_ms,
            )
            .await?;
        Ok(true)
    }

    // -------------------------------------------------------------------------
    // Outbound Inflight & Inbound QoS 2 Dedup (`NS_SESSION = 4`, zero SQL)
    // -------------------------------------------------------------------------

    pub async fn list_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<StoredInflightOut>, BrokerError> {
        self.sessions.list_inflight_out(client_id, generation).await
    }

    pub async fn upsert_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        write: &InflightOutWrite<'_>,
    ) -> Result<Option<u32>, BrokerError> {
        let (ok, chunks) = self
            .sessions
            .upsert_inflight_out(client_id, generation, lease_rev, write)
            .await?;
        if chunks > 0
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_inflight_chunks_written_total
                .fetch_add(u64::from(chunks), Ordering::Relaxed);
        }
        if !ok {
            if let Some(m) = &self.metrics {
                m.mqtt_session_epoch_mismatches_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            return Ok(None);
        }
        Ok(Some(chunks))
    }

    pub async fn delete_inflight_out(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        known_chunks: Option<u32>,
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .delete_inflight_out(client_id, generation, lease_rev, packet_id, known_chunks)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn upsert_inflight_out_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        items: &[InflightOutWrite<'_>],
    ) -> Result<Option<Vec<u32>>, BrokerError> {
        match self
            .sessions
            .upsert_inflight_out_batch(client_id, generation, lease_rev, items)
            .await?
        {
            Some((chunk_counts, chunks_written)) => {
                if chunks_written > 0
                    && let Some(m) = &self.metrics
                {
                    m.mqtt_session_inflight_chunks_written_total
                        .fetch_add(chunks_written, Ordering::Relaxed);
                }
                Ok(Some(chunk_counts))
            }
            None => {
                if let Some(m) = &self.metrics {
                    m.mqtt_session_epoch_mismatches_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(None)
            }
        }
    }

    pub async fn delete_inflight_out_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        items: &[(u16, u32)],
    ) -> Result<bool, BrokerError> {
        let ok = self
            .sessions
            .delete_inflight_out_batch(client_id, generation, lease_rev, items)
            .await?;
        if !ok && let Some(m) = &self.metrics {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(ok)
    }

    pub async fn apply_qos2_in_batch(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        batch: &Qos2InBatch<'_>,
    ) -> Result<Qos2BatchOutcome, BrokerError> {
        if !batch.reserves.is_empty() && take_failpoint(&self.fail_next_qos2_in_inserts) {
            return InternalSnafu {
                message: "injected reserve_qos2_in failure",
            }
            .fail();
        }
        let out = self
            .sessions
            .apply_qos2_in_batch(client_id, generation, lease_rev, batch)
            .await?;
        if out == Qos2BatchOutcome::EpochMismatch
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(out)
    }

    pub async fn list_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
    ) -> Result<Vec<(u16, InflightIn, u64)>, BrokerError> {
        self.sessions.list_qos2_in(client_id, generation).await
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

    pub async fn commit_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        commit: Qos2InCommit,
    ) -> Result<Option<u64>, BrokerError> {
        let rev = self
            .sessions
            .commit_qos2_in(client_id, generation, lease_rev, commit)
            .await?;
        if rev.is_none()
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(rev)
    }

    pub async fn complete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        known: Option<(InflightIn, u64)>,
    ) -> Result<Qos2UpdateOutcome, BrokerError> {
        let out = self
            .sessions
            .complete_qos2_in(client_id, generation, lease_rev, packet_id, known)
            .await?;
        if out == Qos2UpdateOutcome::EpochMismatch
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(out)
    }

    pub async fn update_qos2_retain_intent(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        retain_intent: RetainedIntent,
        known: Option<(InflightIn, u64)>,
    ) -> Result<Qos2UpdateOutcome, BrokerError> {
        let out = self
            .sessions
            .update_qos2_retain_intent(
                client_id,
                generation,
                lease_rev,
                packet_id,
                retain_intent,
                known,
            )
            .await?;
        if out == Qos2UpdateOutcome::EpochMismatch
            && let Some(m) = &self.metrics
        {
            m.mqtt_session_epoch_mismatches_total
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(out)
    }

    pub async fn delete_qos2_in(
        &self,
        client_id: &str,
        generation: Uuid,
        lease_rev: u64,
        packet_id: u16,
        expected_rev: Option<u64>,
    ) -> Result<Qos2DeleteOutcome, BrokerError> {
        let out = self
            .sessions
            .delete_qos2_in(client_id, generation, lease_rev, packet_id, expected_rev)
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

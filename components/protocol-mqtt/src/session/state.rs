//! Per-connection MQTT `SessionState`, Server-to-Client Topic Aliases (§3.3.2.3.4),
//! flow-control send quota (§4.9), and lazy background worker helpers.

use std::collections::{HashMap, VecDeque};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use broker_core::errors::BrokerError;
use broker_core::publish::MqttPublishInput;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::security::{EnhancedAuthSession, Principal};
use bytes::Bytes;
use common::types::StreamId;
use log::warn;
use lru::LruCache;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::codec::{ProtocolVersion, QoS};
use crate::retained::{ResolvedRetained, RetainedScanStream};
use crate::store::{DurableSub, InflightOut, SocketId};
use crate::sub_trie::{SessionDelivery, SharedPublication};
use crate::tailer::StreamOffsetWindow;

use super::{
    DELIVERY_CHANNEL_CAP, MAX_OUTBOUND_TOPIC_ALIAS_CAP, MqttRuntime, RETAINED_DELIVERY_CAP,
    RETAINED_STREAM_JOBS_CAP,
};

const QOS0_WORKER_IDLE_TIMEOUT: Duration = Duration::from_secs(15);
const RETAINED_WORKER_IDLE_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Qos0ForwardJob {
    pub(super) topic: String,
    pub(super) payload: Bytes,
    pub(super) meta: MqttRecordMetadata,
}

pub(super) struct RetainedStreamJob {
    pub(super) stream: RetainedScanStream,
    pub(super) granted_qos: QoS,
    pub(super) sub_ids: Vec<u32>,
    pub(super) no_local_client: Option<String>,
}

/// Outbound unacked QoS 1/2 entry carrying its exact persisted `NS_SESSION` chunk count
/// so `PUBREC`/`PUBCOMP`/`PUBACK` avoid a KV GET probe.
pub(super) struct OutboundInflightEntry {
    pub(super) inflight: InflightOut,
    pub(super) persisted_chunks: Option<u32>,
}

/// Restored `PublishSent` packet waiting for outbound send quota (`[MQTT-4.9.0-2]`) when
/// the client reconnected with a smaller `Receive Maximum` than its pending inflight count.
pub(super) struct PendingInflightResend {
    pub(super) packet_id: u16,
    pub(super) inflight: InflightOut,
    pub(super) chunk_count: u32,
}

/// Active inbound QoS 2 slot cached in `SessionState`.
/// Per MQTT 5.0 §4.9, Receive Maximum is scoped to the current Network Connection:
/// restored `Q` rows from a prior connection keep their cached `kv_rev` for zero-GET
/// `PUBREL` deletion without consuming the new connection's `server_receive_maximum`.
#[derive(Debug, Clone, Copy)]
pub(super) struct InboundQos2Slot {
    pub(super) kv_rev: Option<u64>,
    pub(super) counts_for_receive_max: bool,
}

/// MQTT-3.8.3-3 compares ClientIDs, including when replaying a retained
/// publication from an earlier connection. Apply before queuing either path.
pub(super) fn retained_delivery(
    item: ResolvedRetained,
    granted_qos: QoS,
    sub_ids: &[u32],
    no_local_client: Option<&str>,
) -> Option<SessionDelivery> {
    let mut metadata = item.meta;
    if no_local_client.is_some() && metadata.publisher_client_id.as_deref() == no_local_client {
        return None;
    }
    let msg_qos = QoS::from_u8(metadata.qos).unwrap_or(QoS::AtMostOnce);
    metadata.retain = true;
    let publisher_client_id = metadata.publisher_client_id.clone();
    let shared = Arc::new(SharedPublication {
        topic: item.topic,
        payload: item.payload,
        meta: metadata,
        stream_origin: None,
        share_group: None,
        publisher_client_id,
        preencoded_v5_qos0: None,
    });
    Some(SessionDelivery::from_sub_ids(
        shared,
        granted_qos.min_qos(msg_qos),
        true,
        sub_ids.to_vec(),
    ))
}

/// Per-connection bounded LRU allocator for Server-to-Client Topic Aliases (§3.3.2.3.4).
pub(super) struct OutboundTopicAliases {
    max_aliases: u16,
    next_alias: u16,
    /// `topic -> alias` ordered by recency.
    lru: LruCache<String, u16>,
}

impl OutboundTopicAliases {
    pub(super) fn new(client_max: u16) -> Option<Self> {
        let cap = client_max.min(MAX_OUTBOUND_TOPIC_ALIAS_CAP);
        let nz = NonZeroUsize::new(cap as usize)?;
        Some(Self {
            max_aliases: cap,
            next_alias: 1,
            lru: LruCache::new(nz),
        })
    }

    /// Peek the `(wire_topic, alias, is_new_mapping)` that would be used without mutating state,
    /// so callers only commit the mapping after confirming the packet fits `Maximum Packet Size`.
    pub(super) fn prepare(&self, topic: &str) -> (String, Option<u16>, bool) {
        if topic.is_empty() {
            return (String::new(), None, false);
        }
        if let Some(&alias) = self.lru.peek(topic) {
            return (String::new(), Some(alias), false);
        }
        let alias = if self.next_alias <= self.max_aliases {
            self.next_alias
        } else if let Some((_, &evicted_alias)) = self.lru.peek_lru() {
            evicted_alias
        } else {
            return (topic.to_string(), None, false);
        };
        (topic.to_string(), Some(alias), true)
    }

    /// Commit a mapping previously prepared by [`Self::prepare`] after the packet was sent.
    pub(super) fn commit(&mut self, topic: &str, alias: u16, is_new: bool) {
        if is_new {
            if alias == self.next_alias && self.next_alias <= self.max_aliases {
                self.next_alias += 1;
            } else {
                let _ = self.lru.pop_lru();
            }
            self.lru.put(topic.to_string(), alias);
        } else {
            let _ = self.lru.get(topic);
        }
    }
}

pub(super) struct SessionState {
    pub(super) client_id: String,
    pub(super) principal: Principal,
    pub(super) peer_host: String,
    pub(super) version: ProtocolVersion,
    pub(super) generation: Uuid,
    pub(super) lease_rev: u64,
    pub(super) session_epoch: u64,
    pub(super) socket: SocketId,
    pub(super) connect_expiry_secs: u32,
    pub(super) session_expiry_secs: u32,
    pub(super) keep_alive_secs: u16,
    /// Client-advertised MQTT v5 `Receive Maximum` (initial outbound send quota for this connection).
    pub(super) peer_receive_maximum: usize,
    /// Remaining outbound QoS > 0 `PUBLISH` send quota for the current Network Connection (§4.9).
    pub(super) outbound_send_quota: usize,
    /// Server-advertised MQTT v5 `Receive Maximum` (max unacked inbound QoS 2 on this connection).
    pub(super) server_receive_maximum: usize,
    /// Active inbound QoS 2 `PUBLISH` packets received on the current Network Connection (§4.9).
    pub(super) conn_inbound_qos2_count: usize,
    /// Server-advertised MQTT v5 `Topic Alias Maximum` (inbound alias upper bound).
    pub(super) server_topic_alias_maximum: u16,
    /// Client-advertised MQTT v5 §3.1.2.11.7 `Request Problem Information` (`0x17`).
    pub(super) request_problem_information: bool,
    /// Client-advertised MQTT v5 §3.1.2.11.4 `Maximum Packet Size` (`0x27`).
    pub(super) peer_max_packet_size: Option<u32>,
    /// Negotiated MQTT v5 Enhanced Authentication method (enables §4.12.1 re-authentication).
    pub(super) auth_method: Option<String>,
    /// Active in-progress §4.12.1 re-authentication session, if any.
    pub(super) reauth_session: Option<Box<dyn EnhancedAuthSession>>,
    pub(super) next_packet_id: u16,
    pub(super) inflight_out: HashMap<u16, OutboundInflightEntry>,
    /// Restored `PublishSent` packets queued behind a smaller reconnect `Receive Maximum`.
    pub(super) deferred_inflight_resends: VecDeque<PendingInflightResend>,
    /// Active inbound QoS 2 packet IDs awaiting `PUBREL` mapped to their cached `NS_SESSION`
    /// `Q` row revision and whether they count toward the current connection's Receive Maximum.
    pub(super) inbound_qos2_inflight: HashMap<u16, InboundQos2Slot>,
    /// Shared-subscription group metadata for currently inflight outbound packet IDs.
    pub(super) inflight_share_meta: HashMap<u16, (String, String, StreamId, u64)>,
    /// Highest monotonically persisted or seeded cursor per stream (prevents rewinding).
    pub(super) known_cursors: HashMap<StreamId, u64>,
    pub(super) pending_cursors: HashMap<StreamId, u64>,
    pub(super) pending_cursor_acks: usize,
    pub(super) delivered_offsets: HashMap<StreamId, StreamOffsetWindow>,
    pub(super) inbound_topic_aliases: HashMap<u16, String>,
    pub(super) outbound_topic_aliases: Option<OutboundTopicAliases>,
    pub(super) known_filters: HashMap<String, DurableSub>,
    /// Queued retained or deferred deliveries waiting for outbound send quota.
    pub(super) deferred_outbound: VecDeque<SessionDelivery>,
    /// Lazily initialized outbound delivery channel (allocated only once the connection
    /// installs or restores at least one subscription).
    pub(super) delivery_tx: Option<mpsc::Sender<SessionDelivery>>,
    pub(super) delivery_rx: Option<mpsc::Receiver<SessionDelivery>>,
    /// Ordered per-session QoS 0 forward queue (lazily spawned on first QoS 0 publish and
    /// automatically retired after idle timeout so periodic telemetry clients release RAM).
    pub(super) qos0_tx: Option<mpsc::Sender<Qos0ForwardJob>>,
    pub(super) qos0_worker: Option<JoinHandle<()>>,
    /// Bounded queue feeding the per-connection paginated retained-message streamer (lazily
    /// spawned on first wildcard retained subscribe and automatically retired when idle).
    pub(super) retained_jobs_tx: Option<mpsc::Sender<RetainedStreamJob>>,
    pub(super) retained_rx: Option<mpsc::Receiver<Result<SessionDelivery, Box<BrokerError>>>>,
    pub(super) retained_worker: Option<JoinHandle<()>>,
}

async fn run_qos0_job(rt: &MqttRuntime, job: Qos0ForwardJob) -> bool {
    if !rt.ctx.registry.is_registered_alive() {
        return false;
    }
    let input = MqttPublishInput {
        topic: job.topic,
        payload: job.payload,
        meta: job.meta,
    };
    if let Err(e) = rt.ctx.publish_router.publish_mqtt(input).await {
        warn!("mqtt QoS 0 pipelined publish failed: {e}");
    }
    true
}

async fn run_retained_job(
    mut job: RetainedStreamJob,
    retained_tx: &mpsc::Sender<Result<SessionDelivery, Box<BrokerError>>>,
) -> bool {
    loop {
        match job.stream.next_page().await {
            Ok(Some(items)) => {
                for item in items {
                    let Some(delivery) = retained_delivery(
                        item,
                        job.granted_qos,
                        &job.sub_ids,
                        job.no_local_client.as_deref(),
                    ) else {
                        continue;
                    };
                    if retained_tx.send(Ok(delivery)).await.is_err() {
                        return false;
                    }
                }
            }
            Ok(None) => return true,
            Err(e) => {
                let _ = retained_tx.send(Err(Box::new(e))).await;
                return false;
            }
        }
    }
}

impl SessionState {
    pub(super) fn ensure_delivery_tx(&mut self) -> mpsc::Sender<SessionDelivery> {
        if self.delivery_tx.is_none() {
            let (tx, rx) = mpsc::channel::<SessionDelivery>(DELIVERY_CHANNEL_CAP);
            self.delivery_tx = Some(tx);
            self.delivery_rx = Some(rx);
        }
        self.delivery_tx
            .as_ref()
            .expect("delivery_tx initialized")
            .clone()
    }

    fn spawn_qos0_worker(&mut self, rt: &MqttRuntime) {
        let qos0_cap = rt.ctx.config.mqtt_qos0_max_in_flight.max(16);
        let (qos0_tx, mut qos0_rx) = mpsc::channel::<Qos0ForwardJob>(qos0_cap);
        let qos0_rt = rt.clone();
        let handle = tokio::spawn(async move {
            loop {
                match tokio::time::timeout(QOS0_WORKER_IDLE_TIMEOUT, qos0_rx.recv()).await {
                    Ok(Some(job)) => {
                        if !run_qos0_job(&qos0_rt, job).await {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(_) => {
                        qos0_rx.close();
                        while let Some(job) = qos0_rx.recv().await {
                            if !run_qos0_job(&qos0_rt, job).await {
                                break;
                            }
                        }
                        break;
                    }
                }
            }
        });
        self.qos0_tx = Some(qos0_tx);
        self.qos0_worker = Some(handle);
    }

    /// Enqueue a QoS 0 forward job while preserving per-connection publish order across
    /// idle worker retirements.
    pub(super) async fn enqueue_qos0(&mut self, rt: &MqttRuntime, job: Qos0ForwardJob) -> bool {
        if let Some(tx) = self.qos0_tx.as_ref() {
            match tx.send(job).await {
                Ok(()) => return true,
                Err(mpsc::error::SendError(returned)) => {
                    return Box::pin(self.respawn_and_send_qos0(rt, returned)).await;
                }
            }
        }
        Box::pin(self.respawn_and_send_qos0(rt, job)).await
    }

    async fn respawn_and_send_qos0(&mut self, rt: &MqttRuntime, job: Qos0ForwardJob) -> bool {
        self.qos0_tx = None;
        // Join the retiring worker before spawning a replacement so any racing job
        // drained on close finishes strictly before `job` (MQTT §4.6 ordering).
        if let Some(old_worker) = self.qos0_worker.take() {
            let _ = old_worker.await;
        }
        self.spawn_qos0_worker(rt);
        self.qos0_tx
            .as_ref()
            .expect("qos0_tx initialized")
            .send(job)
            .await
            .is_ok()
    }

    fn spawn_retained_worker(&mut self) {
        let (retained_jobs_tx, mut retained_jobs_rx) =
            mpsc::channel::<RetainedStreamJob>(RETAINED_STREAM_JOBS_CAP);
        let (retained_tx, retained_rx) =
            mpsc::channel::<Result<SessionDelivery, Box<BrokerError>>>(RETAINED_DELIVERY_CAP);
        let handle = tokio::spawn(async move {
            loop {
                match tokio::time::timeout(RETAINED_WORKER_IDLE_TIMEOUT, retained_jobs_rx.recv())
                    .await
                {
                    Ok(Some(job)) => {
                        if !run_retained_job(job, &retained_tx).await {
                            return;
                        }
                    }
                    Ok(None) => return,
                    Err(_) => {
                        if retained_tx.capacity() < RETAINED_DELIVERY_CAP {
                            continue;
                        }
                        retained_jobs_rx.close();
                        while let Some(job) = retained_jobs_rx.recv().await {
                            if !run_retained_job(job, &retained_tx).await {
                                return;
                            }
                        }
                        return;
                    }
                }
            }
        });
        self.retained_jobs_tx = Some(retained_jobs_tx);
        self.retained_rx = Some(retained_rx);
        self.retained_worker = Some(handle);
    }

    pub(super) async fn enqueue_retained_job(&mut self, mut job: RetainedStreamJob) -> bool {
        if let Some(tx) = self.retained_jobs_tx.as_ref() {
            match tx.send(job).await {
                Ok(()) => return true,
                Err(mpsc::error::SendError(returned)) => {
                    job = returned;
                    self.retained_jobs_tx = None;
                    if let Some(old_worker) = self.retained_worker.take() {
                        let _ = old_worker.await;
                    }
                    if let Some(mut old_rx) = self.retained_rx.take() {
                        while let Ok(item) = old_rx.try_recv() {
                            match item {
                                Ok(delivery) => self.deferred_outbound.push_back(delivery),
                                Err(_) => return false,
                            }
                        }
                    }
                }
            }
        }
        self.spawn_retained_worker();
        self.retained_jobs_tx
            .as_ref()
            .expect("retained_jobs_tx initialized")
            .send(job)
            .await
            .is_ok()
    }

    /// Release closed idle worker handles and channel senders so jemalloc can reclaim blocks
    /// even when a client sends no further packets after its worker retires.
    pub(super) fn reap_idle_workers(&mut self) {
        if self.qos0_tx.as_ref().is_some_and(|tx| tx.is_closed()) {
            self.qos0_tx = None;
            self.qos0_worker = None;
        }
        if self.retained_rx.is_none()
            && self
                .retained_jobs_tx
                .as_ref()
                .is_some_and(|tx| tx.is_closed())
        {
            self.retained_jobs_tx = None;
            self.retained_worker = None;
        }
    }

    pub(super) fn alloc_packet_id(&mut self) -> u16 {
        for _ in 0..u16::MAX {
            let pid = self.next_packet_id;
            self.next_packet_id = if pid == u16::MAX { 1 } else { pid + 1 };
            if !self.inflight_out.contains_key(&pid)
                && !self
                    .deferred_inflight_resends
                    .iter()
                    .any(|p| p.packet_id == pid)
            {
                return pid;
            }
        }
        1
    }

    #[inline]
    pub(super) fn can_send_outbound_qos(&self) -> bool {
        self.outbound_send_quota > 0
    }

    #[inline]
    pub(super) fn consume_outbound_quota(&mut self, count: usize) {
        self.outbound_send_quota = self.outbound_send_quota.saturating_sub(count);
    }

    #[inline]
    pub(super) fn replenish_outbound_quota(&mut self, count: usize) {
        self.outbound_send_quota = self
            .outbound_send_quota
            .saturating_add(count)
            .min(self.peer_receive_maximum);
    }

    pub(super) fn insert_inbound_qos2(
        &mut self,
        pid: u16,
        kv_rev: Option<u64>,
        counts_for_receive_max: bool,
    ) {
        match self.inbound_qos2_inflight.get_mut(&pid) {
            Some(existing) => {
                existing.kv_rev = kv_rev;
                if counts_for_receive_max && !existing.counts_for_receive_max {
                    existing.counts_for_receive_max = true;
                    self.conn_inbound_qos2_count += 1;
                }
            }
            None => {
                if counts_for_receive_max {
                    self.conn_inbound_qos2_count += 1;
                }
                self.inbound_qos2_inflight.insert(
                    pid,
                    InboundQos2Slot {
                        kv_rev,
                        counts_for_receive_max,
                    },
                );
            }
        }
    }

    pub(super) fn remove_inbound_qos2(&mut self, pid: u16) -> Option<InboundQos2Slot> {
        let slot = self.inbound_qos2_inflight.remove(&pid)?;
        if slot.counts_for_receive_max {
            self.conn_inbound_qos2_count = self.conn_inbound_qos2_count.saturating_sub(1);
        }
        Some(slot)
    }

    #[inline]
    pub(super) fn inbound_qos2_counts_for_quota(&self, pid: u16) -> bool {
        self.inbound_qos2_inflight
            .get(&pid)
            .is_some_and(|s| s.counts_for_receive_max)
    }
}

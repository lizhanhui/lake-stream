//! Shared per-`StreamId` tailing, `BrokerMesh` delivery dispatcher, and offline Persistent
//! Session catch-up replay with zero-allocation `peek_canonical_topic` filtering.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::mesh::MeshMsg;
use broker_core::record_batch::{
    COPY_HEADER_KEY, CanonicalMessage, MQTT_META_HEADER_KEY, MqttRecordMeta, TOPIC_HEADER_KEY,
    decode_record_batch_to_canonical, peek_canonical_topic,
};
use broker_core::routing::TopicFilter;
use bytes::Bytes;
use common::types::StreamId;
use log::{debug, warn};
use parking_lot::Mutex;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::codec::QoS;
use crate::retained::RetainedStore;
use crate::session::ActiveSessions;
use crate::sub_trie::{LocalSubTrie, SessionDelivery};

const OFFSET_WINDOW_SPAN: u64 = 8_192;

/// Bounded per-stream offset deduplication window.
///
/// Handles out-of-order `StreamAdvance` notifications when multiple stateless brokers append
/// concurrently to the same generalized `AdaptiveTrieGeneralization` stream: offsets within
/// `[max_seen - OFFSET_WINDOW_SPAN, max_seen]` are deduplicated individually via a `BTreeSet`
/// rather than a single monotonic scalar, so an in-process Broker B advance at offset `N+1`
/// never drops a peer Broker A advance at offset `N` arriving milliseconds later over TCP.
#[derive(Debug, Default)]
pub struct StreamOffsetWindow {
    /// Strict floor below which all offsets are known-delivered (e.g., offline catch-up cursor).
    floor: u64,
    max_seen: u64,
    seen: BTreeSet<u64>,
}

impl StreamOffsetWindow {
    /// Advance the strict contiguous floor (used when seeding from a durable catch-up cursor).
    pub fn set_floor(&mut self, floor: u64) {
        if floor > self.floor {
            self.floor = floor;
            self.seen.retain(|&o| o >= floor);
        }
        if floor > self.max_seen {
            self.max_seen = floor;
        }
    }

    /// Record `offset` if not previously observed. Returns `true` if `offset` is new (should be
    /// delivered), or `false` if it was already delivered.
    pub fn mark_if_unseen(&mut self, offset: u64) -> bool {
        if offset < self.floor {
            return false;
        }
        if !self.seen.insert(offset) {
            return false;
        }
        if offset > self.max_seen {
            self.max_seen = offset;
            let new_floor = self.max_seen.saturating_sub(OFFSET_WINDOW_SPAN);
            if new_floor > self.floor {
                self.floor = new_floor;
                self.seen.retain(|&o| o >= self.floor);
            }
        }
        true
    }

    /// Returns `true` if every offset in `[base_offset, next_offset)` has already been seen.
    pub fn range_all_seen(&self, base_offset: u64, next_offset: u64) -> bool {
        if next_offset <= base_offset {
            return true;
        }
        if next_offset <= self.floor {
            return true;
        }
        (base_offset..next_offset).all(|o| o < self.floor || self.seen.contains(&o))
    }
}

/// Dispatches inbound `BrokerMesh` messages (`DirectPublish`, `StreamAdvance`, `SharedDeliver`,
/// `KickSession`, `RetainedChanged`) to local MQTT sessions and shared per-stream readers.
pub struct StreamTailerManager {
    ctx: Arc<BrokerContext>,
    local_subs: Arc<LocalSubTrie>,
    retained: Arc<RetainedStore>,
    active_sessions: Arc<ActiveSessions>,
    /// Bounded per-stream delivered offset windows preventing duplicates while tolerating
    /// cross-broker out-of-order `StreamAdvance` arrivals.
    stream_windows: Mutex<HashMap<StreamId, StreamOffsetWindow>>,
}

impl StreamTailerManager {
    pub fn new(
        ctx: Arc<BrokerContext>,
        local_subs: Arc<LocalSubTrie>,
        retained: Arc<RetainedStore>,
        active_sessions: Arc<ActiveSessions>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            local_subs,
            retained,
            active_sessions,
            stream_windows: Mutex::new(HashMap::new()),
        })
    }

    /// Spawn the background loop receiving all inbound [`MeshMsg`] frames on this broker.
    pub fn spawn_mesh_dispatcher(
        self: &Arc<Self>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let me = self.clone();
        tokio::spawn(async move {
            let mut rx = me.ctx.mesh.subscribe();
            loop {
                tokio::select! {
                    res = rx.recv() => {
                        match res {
                            Ok(MeshMsg::DirectPublish { topic, payload, meta }) => {
                                me.local_subs.fanout_local(&topic, payload, &meta, None, None);
                            }
                            Ok(MeshMsg::StreamAdvance {
                                stream_id,
                                routing_topic,
                                base_offset,
                                next_offset,
                                inline_batch,
                            }) => {
                                me.handle_stream_advance(
                                    stream_id,
                                    routing_topic,
                                    base_offset,
                                    next_offset,
                                    inline_batch,
                                )
                                .await;
                            }
                            Ok(MeshMsg::SharedDeliver {
                                share_group,
                                filter,
                                topic,
                                payload,
                                meta,
                            }) => {
                                me.local_subs.deliver_shared_local(
                                    &share_group,
                                    &filter,
                                    &topic,
                                    payload,
                                    &meta,
                                );
                            }
                            Ok(MeshMsg::KickSession {
                                client_id,
                                new_epoch,
                                reason_code,
                                ..
                            }) => {
                                me.active_sessions
                                    .kick_if_older(&client_id, new_epoch, reason_code);
                            }
                            Ok(MeshMsg::RetainedChanged { topic, deleted }) => {
                                me.retained.apply_index_change(&topic, deleted);
                            }
                            Ok(_) => {}
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                warn!("MQTT mesh dispatcher lagged by {n} messages");
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        })
    }

    async fn handle_stream_advance(
        &self,
        stream_id: StreamId,
        routing_topic: String,
        base_offset: u64,
        next_offset: u64,
        inline_batch: Option<Bytes>,
    ) {
        if next_offset <= base_offset {
            return;
        }
        {
            let map = self.stream_windows.lock();
            if let Some(win) = map.get(&stream_id)
                && win.range_all_seen(base_offset, next_offset)
            {
                return;
            }
        }

        // Fast path: inline single-record batch from MQTT QoS 1/2 publisher (saves 1 EN read RTT).
        if next_offset == base_offset + 1
            && let Some(raw) = inline_batch
        {
            self.fanout_record_batch(stream_id, base_offset, &routing_topic, raw);
            return;
        }

        // Stream read path: fetch once from Primary ExtentNode (0 MySQL on cache hit).
        let mut cursor = base_offset;
        for _ in 0..16 {
            if cursor >= next_offset {
                break;
            }
            match self
                .ctx
                .log_manager
                .read_raw_entries(stream_id, cursor, 512, 4 * 1024 * 1024)
                .await
            {
                Ok((records, _hwm)) => {
                    if records.is_empty() {
                        break;
                    }
                    for rec in records {
                        let rec_base = rec.offset.0;
                        let rec_next = rec.next_offset().0;
                        if rec_next <= cursor {
                            continue;
                        }
                        self.fanout_record_batch(stream_id, rec_base, &routing_topic, rec.payload);
                        cursor = rec_next;
                        if cursor >= next_offset {
                            break;
                        }
                    }
                }
                Err(e) => {
                    debug!(
                        "StreamTailer read_raw_entries(stream={}, offset={}) failed: {e}",
                        stream_id.0, cursor
                    );
                    break;
                }
            }
        }
    }

    fn fanout_record_batch(
        &self,
        stream_id: StreamId,
        batch_base_offset: u64,
        fallback_routing_topic: &str,
        raw_batch: Bytes,
    ) {
        let Ok(decoded) = decode_record_batch_to_canonical(raw_batch) else {
            return;
        };
        let now_ms = unix_now_ms();
        for (rel_off, msg) in decoded {
            if is_secondary_copy(&msg) {
                continue;
            }
            let abs_offset = batch_base_offset.saturating_add(rel_off.max(0) as u64);
            let is_new = {
                let mut map = self.stream_windows.lock();
                map.entry(stream_id).or_default().mark_if_unseen(abs_offset)
            };
            if !is_new {
                continue;
            }
            let (topic, payload, meta) = canonical_to_mqtt(msg, fallback_routing_topic);
            if meta.expiry_at_ms.is_some_and(|exp| exp <= now_ms) {
                continue;
            }
            self.local_subs.fanout_local(
                &topic,
                payload,
                &meta,
                Some((stream_id, abs_offset)),
                None,
            );
        }
    }
}

/// Replay missed records on `stream_id` starting at `from_offset` for a reconnecting Persistent
/// Session, using zero-allocation [`peek_canonical_topic`] to skip non-matching `ATG` entries
/// before decoding payloads.
#[allow(clippy::too_many_arguments)]
pub async fn replay_stream_for_session(
    ctx: &BrokerContext,
    stream_id: StreamId,
    fallback_routing_topic: Option<&str>,
    from_offset: u64,
    filter: &TopicFilter,
    max_qos: QoS,
    retain_as_published: bool,
    sub_ids: &[u32],
    tx: &mpsc::Sender<SessionDelivery>,
) -> u64 {
    let mut cursor = from_offset;
    let now_ms = unix_now_ms();

    for _ in 0..64 {
        let Ok((records, hwm)) = ctx
            .log_manager
            .read_raw_entries(stream_id, cursor, 512, 4 * 1024 * 1024)
            .await
        else {
            break;
        };
        if records.is_empty() {
            cursor = cursor.max(hwm);
            break;
        }
        for rec in records {
            let rec_base = rec.offset.0;
            let rec_next = rec.next_offset().0;
            if rec_next <= cursor {
                continue;
            }
            // Fast zero-allocation topic peek on uncompressed single-record ATG streams.
            if fallback_routing_topic.is_none()
                && let Some(peeked) = peek_canonical_topic(&rec.payload)
                && !filter.matches(peeked)
            {
                cursor = rec_next;
                continue;
            }
            if let Ok(decoded) = decode_record_batch_to_canonical(rec.payload) {
                let fallback = fallback_routing_topic.unwrap_or("");
                for (rel_off, msg) in decoded {
                    let abs_offset = rec_base.saturating_add(rel_off.max(0) as u64);
                    if abs_offset < cursor {
                        continue;
                    }
                    if is_secondary_copy(&msg) {
                        continue;
                    }
                    let (topic, payload, meta) = canonical_to_mqtt(msg, fallback);
                    if topic.is_empty() || !filter.matches(&topic) {
                        continue;
                    }
                    if meta.expiry_at_ms.is_some_and(|exp| exp <= now_ms) {
                        continue;
                    }
                    let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::ExactlyOnce);
                    let delivery = SessionDelivery {
                        topic,
                        payload,
                        meta,
                        granted_qos: max_qos.min_qos(msg_qos),
                        retain_as_published,
                        sub_ids: sub_ids.to_vec(),
                        stream_origin: Some((stream_id, abs_offset)),
                        publisher_client_id: None,
                    };
                    if tx.send(delivery).await.is_err() {
                        return cursor;
                    }
                }
            }
            cursor = rec_next;
        }
        if cursor >= hwm {
            break;
        }
    }
    cursor
}

fn is_secondary_copy(msg: &CanonicalMessage) -> bool {
    msg.headers
        .iter()
        .any(|(k, v)| k == COPY_HEADER_KEY && v.as_deref() == Some(b"1"))
}

fn canonical_to_mqtt(
    msg: CanonicalMessage,
    fallback_routing_topic: &str,
) -> (String, Bytes, MqttRecordMeta) {
    let mut explicit_topic: Option<String> = None;
    let mut parsed_meta: Option<MqttRecordMeta> = None;
    let mut extra_user_props: Vec<(String, String)> = Vec::new();

    for (k, v) in msg.headers {
        if k == MQTT_META_HEADER_KEY {
            if let Some(raw) = v {
                parsed_meta = MqttRecordMeta::decode(&raw);
            }
            continue;
        }
        if k == TOPIC_HEADER_KEY {
            if let Some(raw) = v
                && let Ok(s) = std::str::from_utf8(&raw)
            {
                explicit_topic = Some(s.to_string());
            }
            continue;
        }
        if k == COPY_HEADER_KEY {
            continue;
        }
        let val_str = v
            .as_deref()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_default();
        extra_user_props.push((k, val_str));
    }

    let is_native_mqtt = parsed_meta.is_some();
    let mut meta = parsed_meta.unwrap_or_else(|| MqttRecordMeta {
        // Kafka-produced records are quorum-committed in LakeStream -> eligible up to QoS 2.
        qos: QoS::ExactlyOnce as u8,
        retain: false,
        ..Default::default()
    });
    if !extra_user_props.is_empty() {
        meta.user_properties.extend(extra_user_props);
    }

    let topic = if let Some(t) = explicit_topic {
        t
    } else if !fallback_routing_topic.is_empty() {
        if !is_native_mqtt
            && let Some(ref k) = msg.key
            && !k.is_empty()
        {
            meta.user_properties.push((
                "kafka.key".to_string(),
                String::from_utf8_lossy(k).into_owned(),
            ));
        }
        fallback_routing_topic.to_string()
    } else if let Some(ref k) = msg.key {
        String::from_utf8_lossy(k).into_owned()
    } else {
        String::new()
    };

    let payload = msg.value.unwrap_or_default();
    (topic, payload, meta)
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

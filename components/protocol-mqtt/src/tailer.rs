//! Shared per-`StreamId` tailing, `BrokerMesh` delivery dispatcher, and offline Persistent
//! Session catch-up replay with zero-allocation `peek_canonical_topic` filtering.

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::mesh::MeshMsg;
use broker_core::record_batch::{
    COPY_HEADER_KEY, CanonicalMessage, MQTT_META_HEADER_KEY, MqttRecordMetadata, TOPIC_HEADER_KEY,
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
use crate::session::ActiveSessions;
use crate::sub_trie::{LocalSubTrie, SessionDelivery, SharedPublication};

const OFFSET_WINDOW_MAX_SPARSE: usize = 16_384;
const STREAM_WORKER_QUEUE_CAP: usize = 2048;

/// Bounded per-stream offset deduplication window that NEVER advances `contiguous_floor` over
/// undelivered offsets.
///
/// Handles out-of-order `StreamAdvance` notifications when multiple stateless brokers append
/// concurrently to the same generalized `AdaptiveTrieGeneralization` stream: even if Broker A's
/// offset `N + 9000` arrives before Broker B's offset `N`, `contiguous_floor` stays below `N`
/// until `N` is actually delivered.
#[derive(Debug, Default)]
pub struct StreamOffsetWindow {
    /// Strict contiguous prefix below which every offset has been delivered.
    contiguous_floor: u64,
    /// Sparse set of individually delivered offsets `>= contiguous_floor`.
    seen: BTreeSet<u64>,
}

impl StreamOffsetWindow {
    /// Advance the strict contiguous floor (used when seeding from a durable catch-up cursor).
    pub fn set_floor(&mut self, floor: u64) {
        if floor > self.contiguous_floor {
            self.contiguous_floor = floor;
            self.seen.retain(|&o| o >= floor);
            self.compact_contiguous();
        }
    }

    /// Returns `true` if `offset` has already been delivered.
    pub fn contains(&self, offset: u64) -> bool {
        offset < self.contiguous_floor || self.seen.contains(&offset)
    }

    /// Mark `offset` as delivered. Returns `true` if it was unseen, `false` if duplicate.
    pub fn mark_delivered(&mut self, offset: u64) -> bool {
        if offset < self.contiguous_floor {
            return false;
        }
        if !self.seen.insert(offset) {
            return false;
        }
        self.compact_contiguous();
        // Guard memory strictly against pathological sparse gaps without sliding floor over live gaps:
        // drop only the oldest sparse entry if `seen` exceeds `OFFSET_WINDOW_MAX_SPARSE`.
        while self.seen.len() > OFFSET_WINDOW_MAX_SPARSE {
            let _ = self.seen.pop_first();
        }
        true
    }

    /// Returns `true` if every offset in `[base_offset, next_offset)` is already marked delivered.
    pub fn range_all_seen(&self, base_offset: u64, next_offset: u64) -> bool {
        if next_offset <= base_offset || next_offset <= self.contiguous_floor {
            return true;
        }
        (base_offset..next_offset).all(|o| self.contains(o))
    }

    fn compact_contiguous(&mut self) {
        while self.seen.remove(&self.contiguous_floor) {
            self.contiguous_floor += 1;
        }
    }
}

struct StreamAdvanceWork {
    stream_id: StreamId,
    routing_topic: String,
    base_offset: u64,
    next_offset: u64,
    inline_batch: Option<Bytes>,
}

/// Dispatches inbound `BrokerMesh` messages (`DirectPublish`, `StreamAdvance`, `SharedDeliver`,
/// `KickSession`) to local MQTT sessions and per-`StreamId` worker tasks so slow subscribers on
/// one stream apply backpressure without blocking control messages or other streams.
pub struct StreamTailerManager {
    ctx: Arc<BrokerContext>,
    local_subs: Arc<LocalSubTrie>,
    active_sessions: Arc<ActiveSessions>,
    stream_windows: Mutex<HashMap<StreamId, StreamOffsetWindow>>,
    stream_workers: Mutex<HashMap<StreamId, mpsc::Sender<StreamAdvanceWork>>>,
}

impl StreamTailerManager {
    pub fn new(
        ctx: Arc<BrokerContext>,
        local_subs: Arc<LocalSubTrie>,
        active_sessions: Arc<ActiveSessions>,
    ) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            local_subs,
            active_sessions,
            stream_windows: Mutex::new(HashMap::new()),
            stream_workers: Mutex::new(HashMap::new()),
        })
    }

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
                                let pub_cid = meta.publisher_client_id.as_deref();
                                me.local_subs.fanout_local_qos0(&topic, payload, &meta, pub_cid);
                            }
                            Ok(MeshMsg::StreamAdvance {
                                stream_id,
                                routing_topic,
                                base_offset,
                                next_offset,
                                inline_batch,
                            }) => {
                                me.enqueue_stream_advance(
                                    StreamAdvanceWork {
                                        stream_id,
                                        routing_topic,
                                        base_offset,
                                        next_offset,
                                        inline_batch,
                                    },
                                    shutdown_rx.clone(),
                                );
                            }
                            Ok(MeshMsg::SharedDeliver {
                                share_group,
                                filter,
                                topic,
                                payload,
                                meta,
                                stream_origin,
                            }) => {
                                let subs = me.local_subs.clone();
                                tokio::spawn(async move {
                                    subs.deliver_shared_local(
                                        &share_group,
                                        &filter,
                                        &topic,
                                        payload,
                                        &meta,
                                        stream_origin,
                                    )
                                    .await;
                                });
                            }
                            Ok(MeshMsg::KickSession {
                                client_id,
                                target_incarnation_id,
                                target_conn_id,
                                new_kv_revision: _,
                                reason_code,
                            }) => {
                                let target = crate::store::SocketId {
                                    broker_id: me.ctx.registry.local().broker_id,
                                    incarnation_id: target_incarnation_id,
                                    conn_id: target_conn_id,
                                };
                                me.active_sessions.kick(&client_id, target, reason_code, &me.local_subs);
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
            me.stream_workers.lock().clear();
        })
    }

    fn enqueue_stream_advance(
        self: &Arc<Self>,
        work: StreamAdvanceWork,
        shutdown_rx: watch::Receiver<bool>,
    ) {
        let tx = {
            let mut workers = self.stream_workers.lock();
            if let Some(existing) = workers.get(&work.stream_id)
                && !existing.is_closed()
            {
                existing.clone()
            } else {
                let (tx, mut rx) = mpsc::channel::<StreamAdvanceWork>(STREAM_WORKER_QUEUE_CAP);
                let me = self.clone();
                let mut sd = shutdown_rx;
                tokio::spawn(async move {
                    loop {
                        let item = tokio::select! {
                            maybe = rx.recv() => match maybe {
                                Some(w) => w,
                                None => break,
                            },
                            _ = sd.changed() => {
                                if *sd.borrow() {
                                    break;
                                }
                                continue;
                            }
                        };
                        me.handle_stream_advance(item).await;
                    }
                });
                workers.insert(work.stream_id, tx.clone());
                tx
            }
        };
        if let Err(mpsc::error::TrySendError::Full(w)) = tx.try_send(work) {
            tokio::spawn(async move {
                let _ = tx.send(w).await;
            });
        }
    }

    async fn handle_stream_advance(&self, work: StreamAdvanceWork) {
        let StreamAdvanceWork {
            stream_id,
            routing_topic,
            base_offset,
            next_offset,
            inline_batch,
        } = work;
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

        if next_offset == base_offset + 1
            && let Some(raw) = inline_batch
        {
            self.fanout_record_batch(stream_id, base_offset, &routing_topic, raw)
                .await;
            return;
        }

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
                        self.fanout_record_batch(stream_id, rec_base, &routing_topic, rec.payload)
                            .await;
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

    async fn fanout_record_batch(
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
            let already_seen = {
                let map = self.stream_windows.lock();
                map.get(&stream_id).is_some_and(|w| w.contains(abs_offset))
            };
            if already_seen {
                continue;
            }

            let (topic, payload, meta) = canonical_to_mqtt(msg, fallback_routing_topic);
            if meta.expiry_at_ms.is_some_and(|exp| exp <= now_ms) {
                self.stream_windows
                    .lock()
                    .entry(stream_id)
                    .or_default()
                    .mark_delivered(abs_offset);
                continue;
            }

            let pub_cid = meta.publisher_client_id.clone();
            let delivered = self
                .local_subs
                .fanout_local_reliable(
                    &topic,
                    payload,
                    &meta,
                    Some((stream_id, abs_offset)),
                    pub_cid.as_deref(),
                )
                .await;

            // Mark seen ONLY AFTER all matching live QoS 1/2 subscribers accepted the delivery.
            if delivered {
                self.stream_windows
                    .lock()
                    .entry(stream_id)
                    .or_default()
                    .mark_delivered(abs_offset);
            }
        }
    }
}

/// Only entries inside the snapshot are eligible, even if a later read
/// returns a batch straddling the cutoff or a whole page of newer records.
fn replay_batch(remaining: &Range<u64>, batch: Range<u64>) -> Option<Range<u64>> {
    let offsets = remaining.start.max(batch.start)..remaining.end.min(batch.end);
    (!offsets.is_empty()).then_some(offsets)
}

/// Target stream range and subscription options for replaying missed records
/// to a reconnecting Persistent Session.
pub struct SessionReplayTarget<'a> {
    pub client_id: &'a str,
    pub stream_id: StreamId,
    pub fallback_routing_topic: Option<&'a str>,
    pub offsets: Range<u64>,
    pub filter: &'a TopicFilter,
    pub max_qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub sub_ids: &'a [u32],
}

/// Replay missed records on `target.stream_id` within `target.offsets` for a reconnecting Persistent
/// Session, using zero-allocation [`peek_canonical_topic`] to skip non-matching `ATG` entries
/// before decoding payloads.
pub async fn replay_stream_for_session(
    ctx: &BrokerContext,
    target: SessionReplayTarget<'_>,
    tx: &mpsc::Sender<SessionDelivery>,
) -> u64 {
    let SessionReplayTarget {
        client_id,
        stream_id,
        fallback_routing_topic,
        offsets,
        filter,
        max_qos,
        no_local,
        retain_as_published,
        sub_ids,
    } = target;
    let mut cursor = offsets.start;
    let now_ms = unix_now_ms();

    for _ in 0..64 {
        if cursor >= offsets.end {
            break;
        }
        let Ok((records, hwm)) = ctx
            .log_manager
            .read_raw_entries(stream_id, cursor, 512, 4 * 1024 * 1024)
            .await
        else {
            break;
        };
        if records.is_empty() {
            cursor = cursor.max(hwm.min(offsets.end));
            break;
        }
        for rec in records {
            let rec_base = rec.offset.0;
            let rec_next = rec.next_offset().0;
            if rec_base >= offsets.end {
                return offsets.end;
            }
            let Some(eligible) = replay_batch(&(cursor..offsets.end), rec_base..rec_next) else {
                continue;
            };
            if fallback_routing_topic.is_none()
                && let Some(peeked) = peek_canonical_topic(&rec.payload)
                && !filter.matches(peeked)
            {
                cursor = eligible.end;
                continue;
            }
            if let Ok(decoded) = decode_record_batch_to_canonical(rec.payload) {
                let fallback = fallback_routing_topic.unwrap_or("");
                for (rel_off, msg) in decoded {
                    let abs_offset = rec_base.saturating_add(rel_off.max(0) as u64);
                    if !eligible.contains(&abs_offset) {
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
                    // [MQTT-3.8.3-3]: Honor No Local on offline Persistent Session replay.
                    if no_local && meta.publisher_client_id.as_deref() == Some(client_id) {
                        continue;
                    }
                    let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::ExactlyOnce);
                    let pub_cid = meta.publisher_client_id.clone();
                    let shared = Arc::new(SharedPublication {
                        topic,
                        payload,
                        meta,
                        stream_origin: Some((stream_id, abs_offset)),
                        share_group: None,
                        publisher_client_id: pub_cid,
                        preencoded_v5_qos0: None,
                    });
                    let delivery = SessionDelivery::from_sub_ids(
                        shared,
                        max_qos.min_qos(msg_qos),
                        retain_as_published,
                        sub_ids.to_vec(),
                    );
                    if tx.send(delivery).await.is_err() {
                        return cursor;
                    }
                }
            }
            cursor = eligible.end;
        }
        if cursor >= hwm {
            break;
        }
    }
    cursor
}

/// Re-read a single MQTT payload from LakeStream at `(stream_id, target_offset)` when
/// hydrating a [`crate::store::InflightRecordRef`] during persistent session restore.
pub async fn read_payload_at_offset(
    ctx: &BrokerContext,
    stream_id: StreamId,
    target_offset: u64,
    expected_payload_len: u32,
) -> Result<Option<Bytes>, BrokerError> {
    let max_bytes = expected_payload_len
        .saturating_add(64 * 1024)
        .max(256 * 1024);
    let (records, _hwm) = ctx
        .log_manager
        .read_raw_entries(stream_id, target_offset, 4, max_bytes)
        .await?;
    for rec in records {
        let rec_base = rec.offset.0;
        let rec_next = rec.next_offset().0;
        if target_offset < rec_base || target_offset >= rec_next {
            continue;
        }
        let Ok(decoded) = decode_record_batch_to_canonical(rec.payload) else {
            return Ok(None);
        };
        for (rel_off, msg) in decoded {
            let abs_off = rec_base.saturating_add(rel_off.max(0) as u64);
            if abs_off == target_offset {
                return Ok(Some(msg.value.unwrap_or_default()));
            }
        }
    }
    Ok(None)
}

fn is_secondary_copy(msg: &CanonicalMessage) -> bool {
    msg.headers
        .iter()
        .any(|(k, v)| k == COPY_HEADER_KEY && v.as_deref() == Some(b"1"))
}

fn canonical_to_mqtt(
    msg: CanonicalMessage,
    fallback_routing_topic: &str,
) -> (String, Bytes, MqttRecordMetadata) {
    let mut explicit_topic: Option<String> = None;
    let mut parsed_meta: Option<MqttRecordMetadata> = None;
    let mut extra_user_props: Vec<(String, String)> = Vec::new();

    for (k, v) in msg.headers {
        if k == MQTT_META_HEADER_KEY {
            if let Some(raw) = v {
                parsed_meta = MqttRecordMetadata::decode(&raw);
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
    let mut meta = parsed_meta.unwrap_or_else(|| MqttRecordMetadata {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_cannot_follow_a_growing_stream_after_unsuback() {
        // A full replay queue delays the second page until after UNSUBACK.
        // Neither the tail of that page nor a newer page belongs to the old filter.
        let remaining = 512..600;
        assert_eq!(replay_batch(&remaining, 500..576), Some(512..576));
        assert_eq!(replay_batch(&remaining, 576..640), Some(576..600));
        assert_eq!(replay_batch(&remaining, 600..640), None);
        assert_eq!(replay_batch(&remaining, 640..1024), None);
    }

    #[test]
    fn offset_window_does_not_skip_undelivered_gap_on_large_out_of_order_jump() {
        let mut w = StreamOffsetWindow::default();
        // Offset N+9000 arrives before offset N -> N must NOT be skipped!
        assert!(w.mark_delivered(9_050));
        assert!(!w.contains(50));
        assert!(w.mark_delivered(50));
        assert!(!w.mark_delivered(50)); // duplicate rejected
    }
}

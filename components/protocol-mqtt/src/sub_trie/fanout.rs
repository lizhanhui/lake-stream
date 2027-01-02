//! Local QoS 0 / QoS 1-2 fan-out and shared-subscription round-robin delivery for [`LocalSubTrie`].

use std::collections::HashMap;
use std::sync::Arc;

use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use tokio::sync::mpsc;

use super::{
    LocalSubTrie, LocalSubscriber, MatchedLocalSub, RELIABLE_DELIVERY_TIMEOUT, SessionDelivery,
    SharedPublication, merge_matched, preencode_v5_qos0,
};
use crate::codec::QoS;

impl LocalSubTrie {
    /// Best-effort non-blocking fan-out for QoS 0 (`DirectPublish`).
    pub fn fanout_local_qos0(
        &self,
        topic: &str,
        payload: Bytes,
        meta: &MqttRecordMetadata,
        publisher_client_id: Option<&str>,
    ) {
        if topic.is_empty() {
            return;
        }
        let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::AtMostOnce);
        let segments: Vec<&str> = topic.split('/').collect();
        let st = self.state.read();
        let mut maps = Vec::new();
        if topic.starts_with('$') {
            st.dollar_root
                .collect_matching_maps(&segments, 0, &mut maps);
        } else {
            st.standard_root
                .collect_matching_maps(&segments, 0, &mut maps);
        }
        if maps.is_empty() {
            return;
        }
        // Single-node fast path (zero HashMap allocation, zero client_id clones, one shared
        // `Arc<SharedPublication>` across all matching subscribers).
        if maps.len() == 1 {
            let map = maps[0];
            let preencoded = (msg_qos == QoS::AtMostOnce && map.len() >= 4)
                .then(|| preencode_v5_qos0(topic, &payload, meta))
                .flatten();
            let shared = Arc::new(SharedPublication {
                topic: topic.to_string(),
                payload,
                meta: meta.clone(),
                stream_origin: None,
                share_group: None,
                publisher_client_id: publisher_client_id.map(str::to_string),
                preencoded_v5_qos0: preencoded,
            });
            for sub in map.values() {
                if sub.no_local
                    && publisher_client_id.is_some_and(|pub_cid| pub_cid == sub.client_id)
                {
                    continue;
                }
                let granted_qos = sub.max_qos.min_qos(msg_qos);
                let delivery = SessionDelivery::from_sub_id(
                    Arc::clone(&shared),
                    granted_qos,
                    sub.retain_as_published,
                    sub.sub_id,
                );
                let _ = sub.tx.try_send(delivery);
            }
            return;
        }
        let mut matched = HashMap::new();
        for map in maps {
            for sub in map.values() {
                merge_matched(&mut matched, sub);
            }
        }
        drop(st);
        let preencoded = (msg_qos == QoS::AtMostOnce && matched.len() >= 4)
            .then(|| preencode_v5_qos0(topic, &payload, meta))
            .flatten();
        let shared = Arc::new(SharedPublication {
            topic: topic.to_string(),
            payload,
            meta: meta.clone(),
            stream_origin: None,
            share_group: None,
            publisher_client_id: publisher_client_id.map(str::to_string),
            preencoded_v5_qos0: preencoded,
        });
        for (_, m) in matched {
            if m.all_no_local
                && publisher_client_id.is_some_and(|pub_cid| pub_cid == m.sub.client_id)
            {
                continue;
            }
            let granted_qos = m.max_qos.min_qos(msg_qos);
            let delivery = SessionDelivery::from_sub_ids(
                Arc::clone(&shared),
                granted_qos,
                m.retain_as_published,
                m.sub_ids,
            );
            let _ = m.sub.tx.try_send(delivery);
        }
    }

    /// Backpressure-aware reliable fan-out for durable QoS 1/2 stream entries.
    ///
    /// Returns `true` if every active matching QoS 1/2 subscriber accepted the delivery (either
    /// immediately or after awaiting channel capacity), so the caller marks the offset seen ONLY
    /// AFTER delivery is queued (never dropping QoS 1/2 on a full channel!).
    pub async fn fanout_local_reliable(
        &self,
        topic: &str,
        payload: Bytes,
        meta: &MqttRecordMetadata,
        stream_origin: Option<(StreamId, u64)>,
        publisher_client_id: Option<&str>,
    ) -> bool {
        let matched = self.collect_matched(topic);
        if matched.is_empty() {
            return true;
        }
        let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::AtMostOnce);
        let preencoded = (matched.len() >= 4)
            .then(|| preencode_v5_qos0(topic, &payload, meta))
            .flatten();
        let shared = Arc::new(SharedPublication {
            topic: topic.to_string(),
            payload,
            meta: meta.clone(),
            stream_origin,
            share_group: None,
            publisher_client_id: publisher_client_id.map(str::to_string),
            preencoded_v5_qos0: preencoded,
        });
        let mut all_delivered = true;
        let mut backpressured = Vec::new();

        for (_, m) in matched {
            if m.all_no_local
                && publisher_client_id.is_some_and(|pub_cid| pub_cid == m.sub.client_id)
            {
                continue;
            }
            let granted = m.max_qos.min_qos(msg_qos);
            let delivery = SessionDelivery::from_sub_ids(
                Arc::clone(&shared),
                granted,
                m.retain_as_published,
                m.sub_ids,
            );
            match m.sub.tx.try_send(delivery) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(d)) => {
                    if granted != QoS::AtMostOnce {
                        backpressured.push((m.sub.tx, d));
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }

        for (tx, delivery) in backpressured {
            match tokio::time::timeout(RELIABLE_DELIVERY_TIMEOUT, tx.send(delivery)).await {
                Ok(Ok(())) => {}
                Ok(Err(_closed)) => {}
                Err(_timeout) => {
                    all_delivered = false;
                }
            }
        }
        all_delivered
    }

    fn collect_matched(&self, topic: &str) -> HashMap<String, MatchedLocalSub> {
        let mut matched = HashMap::new();
        if topic.is_empty() {
            return matched;
        }
        let segments: Vec<&str> = topic.split('/').collect();
        let st = self.state.read();
        let mut maps = Vec::new();
        if topic.starts_with('$') {
            st.dollar_root
                .collect_matching_maps(&segments, 0, &mut maps);
        } else {
            st.standard_root
                .collect_matching_maps(&segments, 0, &mut maps);
        }
        for map in maps {
            for sub in map.values() {
                merge_matched(&mut matched, sub);
            }
        }
        matched
    }

    /// Deliver one shared-subscription message to a single local group member via round-robin,
    /// applying backpressure for QoS 1/2 and failing over to another local member if a socket closed.
    pub async fn deliver_shared_local(
        &self,
        share_group: &str,
        filter: &str,
        topic: &str,
        payload: Bytes,
        meta: &MqttRecordMetadata,
        stream_origin: Option<(StreamId, u64)>,
    ) {
        let candidates: Vec<LocalSubscriber> = {
            let mut st = self.state.write();
            let key = (share_group.to_string(), filter.to_string());
            let Some(entry) = st.shared_groups.get_mut(&key) else {
                return;
            };
            if entry.members.is_empty() {
                return;
            }
            let n = entry.members.len();
            let start = entry.rr_cursor % n;
            entry.rr_cursor = entry.rr_cursor.wrapping_add(1);
            (0..n)
                .map(|i| entry.members[(start + i) % n].clone())
                .collect()
        };

        let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::AtMostOnce);
        let shared = Arc::new(SharedPublication {
            topic: topic.to_string(),
            payload,
            meta: meta.clone(),
            stream_origin,
            share_group: Some((share_group.to_string(), filter.to_string())),
            publisher_client_id: meta.publisher_client_id.clone(),
            preencoded_v5_qos0: None,
        });
        for chosen in candidates {
            let granted = chosen.max_qos.min_qos(msg_qos);
            let delivery = SessionDelivery::from_sub_id(
                Arc::clone(&shared),
                granted,
                chosen.retain_as_published,
                chosen.sub_id,
            );
            if granted == QoS::AtMostOnce {
                if chosen.tx.try_send(delivery).is_ok() {
                    return;
                }
            } else if tokio::time::timeout(RELIABLE_DELIVERY_TIMEOUT, chosen.tx.send(delivery))
                .await
                .is_ok_and(|r| r.is_ok())
            {
                return;
            }
        }
    }
}

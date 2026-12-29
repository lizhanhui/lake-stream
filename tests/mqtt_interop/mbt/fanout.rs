//! Fanout oracle verifying non-shared delivery, `$share` group routing, offline queuing,
//! retained state updates, and MQTT 5.0 property propagation.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use bytes::Bytes;
use protocol_mqtt::codec::{Packet, ProtocolVersion, PublishPacket, QoS};

use super::MbtHarness;
use super::model::{ExpectedMsg, RetainedEntry, match_non_shared, parse_share, topic_matches};

/// Published message metadata checked by [`MbtHarness::verify_publish_fanout`].
#[derive(Clone, Copy)]
pub(super) struct ExpectedPublish<'a> {
    pub(super) publisher_id: &'a str,
    pub(super) topic: &'a str,
    pub(super) payload: &'a Bytes,
    pub(super) pub_qos: QoS,
    pub(super) pub_retain: bool,
    pub(super) user_properties: &'a [(String, String)],
    pub(super) pfi: Option<u8>,
    pub(super) content_type: Option<&'a str>,
}

impl MbtHarness {
    /// Verify a published message (live publish or fired Will) is delivered accurately to every
    /// connected non-shared subscriber, exactly once per matching `$share` group, and queued for
    /// offline persistent sessions when QoS > 0.
    pub(super) async fn verify_publish_fanout(
        &mut self,
        expected: ExpectedPublish<'_>,
        mut pre_buffered: HashMap<usize, Vec<PublishPacket>>,
    ) {
        let ExpectedPublish {
            publisher_id,
            topic,
            payload,
            pub_qos,
            pub_retain,
            user_properties,
            pfi,
            content_type,
        } = expected;
        // 1. Update reference retained store.
        if pub_retain {
            if payload.is_empty() {
                self.retained.remove(topic);
            } else {
                self.retained.insert(
                    topic.to_string(),
                    RetainedEntry {
                        publisher_id: publisher_id.to_owned(),
                        payload: payload.clone(),
                        qos: pub_qos,
                        user_properties: user_properties.to_vec(),
                        payload_format_indicator: pfi,
                        content_type: content_type.map(str::to_string),
                    },
                );
            }
        }

        // 2. Check non-shared expectations for connected slots & queue offline persistent slots.
        let mut expected_non_shared: HashMap<usize, (QoS, bool, BTreeSet<u32>)> = HashMap::new();
        type ShareMember = (usize, QoS, bool, Option<u32>);
        let mut share_groups: BTreeMap<String, Vec<ShareMember>> = BTreeMap::new();

        for (idx, slot) in self.slots.iter_mut().enumerate() {
            let sub_id = slot.client_id.clone();
            let is_live = slot.live.is_some();
            let Some(ref mut sess) = slot.session else {
                continue;
            };
            if let Some((max_qos, any_rap, sub_ids)) =
                match_non_shared(sess, &sub_id, publisher_id, topic)
            {
                if is_live {
                    let granted = pub_qos.min_qos(max_qos);
                    expected_non_shared.insert(idx, (granted, any_rap && pub_retain, sub_ids));
                } else if pub_qos != QoS::AtMostOnce {
                    sess.offline_expected.push(ExpectedMsg {
                        topic: topic.to_string(),
                        payload: payload.clone(),
                        max_expected_qos: pub_qos.min_qos(max_qos),
                        user_properties: user_properties.to_vec(),
                        payload_format_indicator: pfi,
                        content_type: content_type.map(str::to_string),
                    });
                }
            }
            if is_live {
                for (filter, sub) in &sess.subscriptions {
                    if let Some((group, _)) = parse_share(filter)
                        && topic_matches(filter, topic)
                    {
                        share_groups.entry(group.to_string()).or_default().push((
                            idx,
                            pub_qos.min_qos(sub.max_qos),
                            sub.retain_as_published && pub_retain,
                            sub.sub_id,
                        ));
                    }
                }
            }
        }

        // 3. Collect all deliveries arriving at connected clients.
        let mut received_by_slot: HashMap<usize, Vec<PublishPacket>> = HashMap::new();
        for idx in 0..self.slots.len() {
            let mut got = pre_buffered.remove(&idx).unwrap_or_default();
            let expected_ns = expected_non_shared.get(&idx);
            let maybe_shared = share_groups
                .values()
                .any(|members| members.iter().any(|(m, _, _, _)| *m == idx));
            let Some(ref mut live) = self.slots[idx].live else {
                continue;
            };
            // Wait up to 4s until the expected non-shared delivery arrives — even if a
            // concurrent `$share` delivery for the same client arrived first!
            if let Some((exp_qos, exp_retain, _)) = expected_ns {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
                while !got.iter().any(|p| {
                    p.topic == topic
                        && p.payload == *payload
                        && p.qos == *exp_qos
                        && p.retain == *exp_retain
                }) {
                    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    match live.wire.recv(rem).await {
                        Some(Packet::Publish(p)) => {
                            live.wire.ack_inbound_publish(&p).await;
                            got.push(p);
                        }
                        other => self.fail(format!(
                            "slot {} expected PUBLISH on '{}' payload={:?}, got {other:?} (already received={got:?})",
                            self.slots[idx].client_id, topic, payload
                        )),
                    }
                }
            }
            // Brief drain window for potential shared delivery or unexpected duplicate.
            let drain_ms = if maybe_shared { 250 } else { 80 };
            while let Some(pkt) = live.wire.recv(Duration::from_millis(drain_ms)).await {
                match pkt {
                    Packet::Publish(p) => {
                        live.wire.ack_inbound_publish(&p).await;
                        got.push(p);
                    }
                    other => self.fail(format!(
                        "slot {} received unexpected non-PUBLISH during fanout: {other:?}",
                        self.slots[idx].client_id
                    )),
                }
            }
            received_by_slot.insert(idx, got);
        }

        // 4. Match and remove non-shared expected deliveries first.
        for (idx, (exp_qos, exp_retain, exp_sub_ids)) in &expected_non_shared {
            let version = self.slots[*idx].live.as_ref().unwrap().wire.version;
            let got = received_by_slot.get_mut(idx).unwrap();
            let pos = got.iter().position(|p| {
                p.topic == topic
                    && p.payload == *payload
                    && p.qos == *exp_qos
                    && p.retain == *exp_retain
            });
            let Some(pos) = pos else {
                self.fail(format!(
                    "slot {} missing expected non-shared delivery topic='{topic}' qos={exp_qos:?} \
                     retain={exp_retain} payload={payload:?}; received={got:?}",
                    self.slots[*idx].client_id
                ));
            };
            let pkt = got.remove(pos);
            if version == ProtocolVersion::V5 {
                let got_sids: BTreeSet<u32> = pkt
                    .properties
                    .subscription_identifiers
                    .iter()
                    .copied()
                    .collect();
                if got_sids != *exp_sub_ids {
                    self.fail(format!(
                        "slot {} sub_ids mismatch on '{topic}': expected {exp_sub_ids:?}, got {got_sids:?}",
                        self.slots[*idx].client_id
                    ));
                }
                if pkt.properties.user_properties != user_properties {
                    self.fail(format!(
                        "slot {} user_properties mismatch on '{topic}': expected {user_properties:?}, got {:?}",
                        self.slots[*idx].client_id, pkt.properties.user_properties
                    ));
                }
                if pkt.properties.payload_format_indicator != pfi {
                    self.fail(format!(
                        "slot {} PFI mismatch on '{topic}': expected {pfi:?}, got {:?}",
                        self.slots[*idx].client_id, pkt.properties.payload_format_indicator
                    ));
                }
                if pkt.properties.content_type.as_deref() != content_type {
                    self.fail(format!(
                        "slot {} content_type mismatch on '{topic}': expected {content_type:?}, got {:?}",
                        self.slots[*idx].client_id, pkt.properties.content_type
                    ));
                }
            }
        }

        // 5. Verify each matching `$share` group delivered to EXACTLY ONE member.
        for (group, members) in &share_groups {
            let mut delivered_count = 0usize;
            for (idx, exp_qos, exp_retain, _) in members {
                let got = received_by_slot.get_mut(idx).unwrap();
                if let Some(pos) = got.iter().position(|p| {
                    p.topic == topic
                        && p.payload == *payload
                        && p.qos == *exp_qos
                        && p.retain == *exp_retain
                }) {
                    got.remove(pos);
                    delivered_count += 1;
                }
            }
            if delivered_count != 1 {
                self.fail(format!(
                    "$share group '{group}' on '{topic}' expected exactly 1 delivery across \
                     {} members, got {delivered_count}; leftover={received_by_slot:?}",
                    members.len()
                ));
            }
        }

        // 6. Verify ZERO stray/unexpected deliveries on any connected client.
        for (idx, leftover) in received_by_slot {
            if !leftover.is_empty() {
                self.fail(format!(
                    "slot {} received unexpected extra PUBLISH packet(s) after fanout on '{topic}': {leftover:?}",
                    self.slots[idx].client_id
                ));
            }
        }
    }
}

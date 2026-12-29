//! `SUBSCRIBE`, `UNSUBSCRIBE`, and `PUBLISH` state-machine transition steps.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use bytes::Bytes;
use protocol_mqtt::codec::{
    AckPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubscribeFilter,
    SubscribePacket, UnsubscribePacket, reason,
};

use super::MbtHarness;
use super::fanout::ExpectedPublish;
use super::model::{FILTERS, ModelSub, RetainedEntry, TOPICS, parse_share, topic_matches};
use super::wire::recv_until_control;

impl MbtHarness {
    fn retained_for_subscription(
        &self,
        filter: &str,
        subscriber_id: &str,
        no_local: bool,
        max_qos: QoS,
    ) -> BTreeMap<String, (RetainedEntry, QoS)> {
        // MQTT-3.8.3-3 compares ClientIDs, even across Clean Start and protocol changes.
        self.retained
            .iter()
            .filter(|(topic, entry)| {
                topic_matches(filter, topic) && !(no_local && entry.publisher_id == subscriber_id)
            })
            .map(|(topic, entry)| (topic.clone(), (entry.clone(), max_qos.min_qos(entry.qos))))
            .collect()
    }

    pub(super) async fn step_subscribe(&mut self, step: usize, idx: usize) {
        let filter = (*self.rng.choose(FILTERS)).to_string();
        let is_shared = parse_share(&filter).is_some();
        let max_qos = self.random_qos();
        let version = self.slots[idx].live.as_ref().unwrap().wire.version;
        let no_local = version == ProtocolVersion::V5 && !is_shared && self.rng.bool();
        let retain_as_published = version == ProtocolVersion::V5 && self.rng.bool();
        let retain_handling = if version == ProtocolVersion::V5 {
            self.rng.usize(3) as u8
        } else {
            0
        };
        let sub_id = if version == ProtocolVersion::V5 && self.rng.bool() {
            Some((self.rng.usize(99) + 1) as u32)
        } else {
            None
        };

        let cid = self.slots[idx].client_id.clone();
        self.log_step(
            step,
            format!(
                "Subscribe({cid}, filter='{filter}', qos={max_qos:?}, no_local={no_local}, \
                 rap={retain_as_published}, rh={retain_handling}, sub_id={sub_id:?})"
            ),
        );

        let existed = self.slots[idx]
            .session
            .as_ref()
            .unwrap()
            .subscriptions
            .contains_key(&filter);
        let expect_retained = !is_shared
            && match retain_handling {
                0 => true,
                1 => !existed,
                _ => false,
            };

        let mut expected_retained = if expect_retained {
            self.retained_for_subscription(&filter, &cid, no_local, max_qos)
        } else {
            BTreeMap::new()
        };

        let live = self.slots[idx].live.as_mut().unwrap();
        let pid = live.wire.alloc_pid();
        live.wire
            .send(&Packet::Subscribe(SubscribePacket {
                packet_id: pid,
                subscription_identifier: sub_id,
                filters: vec![SubscribeFilter {
                    filter: filter.clone(),
                    max_qos,
                    no_local,
                    retain_as_published,
                    retain_handling,
                }],
            }))
            .await;

        let (suback_pkt, mut got_retained) =
            match recv_until_control(live, Duration::from_secs(4), |p| {
                matches!(p, Packet::SubAck(_))
            })
            .await
            {
                Ok(v) => v,
                Err(e) => self.fail(format!("Subscribe({cid}, '{filter}') failed: {e}")),
            };

        match suback_pkt {
            Packet::SubAck(sa) => {
                if sa.packet_id != pid || sa.reason_codes != vec![max_qos as u8] {
                    self.fail(format!(
                        "Subscribe({cid}, '{filter}') bad SUBACK: {sa:?}, expected pid={pid} qos={max_qos:?}"
                    ));
                }
            }
            _ => unreachable!(),
        }

        // Collect all expected retained messages delivered right after SUBACK.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while got_retained.len() < expected_retained.len() {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                break;
            }
            match live.wire.recv(rem).await {
                Some(Packet::Publish(p)) => {
                    live.wire.ack_inbound_publish(&p).await;
                    got_retained.push(p);
                }
                other => self.fail(format!(
                    "Subscribe({cid}, '{filter}') expected {} retained msgs, got {} then {other:?}",
                    expected_retained.len(),
                    got_retained.len()
                )),
            }
        }
        // Check no extra stray retained deliveries arrived.
        if let Some(extra) = live.wire.recv(Duration::from_millis(80)).await {
            self.fail(format!(
                "Subscribe({cid}, '{filter}') received unexpected extra packet after retained set: {extra:?}"
            ));
        }

        if got_retained.len() != expected_retained.len() {
            self.fail(format!(
                "Subscribe({cid}, '{filter}') retained count mismatch: expected {} ({:?}), got {} ({:?})",
                expected_retained.len(),
                expected_retained.keys().collect::<Vec<_>>(),
                got_retained.len(),
                got_retained.iter().map(|p| &p.topic).collect::<Vec<_>>()
            ));
        }
        for p in &got_retained {
            let Some((exp_entry, exp_qos)) = expected_retained.remove(&p.topic) else {
                self.fail(format!(
                    "Subscribe({cid}, '{filter}') unexpected or duplicate retained topic '{}'",
                    p.topic
                ));
            };
            if !p.retain || p.payload != exp_entry.payload || p.qos != exp_qos {
                self.fail(format!(
                    "Subscribe({cid}, '{filter}') retained mismatch on '{}': expected qos={exp_qos:?} \
                     retain=true payload={:?}, got qos={:?} retain={} payload={:?}",
                    p.topic, exp_entry.payload, p.qos, p.retain, p.payload
                ));
            }
            if version == ProtocolVersion::V5 {
                let exp_sids: Vec<u32> = sub_id.into_iter().collect();
                if p.properties.subscription_identifiers != exp_sids {
                    self.fail(format!(
                        "Subscribe({cid}, '{filter}') retained sub_ids mismatch: expected {exp_sids:?}, got {:?}",
                        p.properties.subscription_identifiers
                    ));
                }
                if p.properties.user_properties != exp_entry.user_properties {
                    self.fail(format!(
                        "Subscribe({cid}, '{filter}') retained user_properties mismatch: expected {:?}, got {:?}",
                        exp_entry.user_properties, p.properties.user_properties
                    ));
                }
                if p.properties.payload_format_indicator != exp_entry.payload_format_indicator
                    || p.properties.content_type != exp_entry.content_type
                {
                    self.fail(format!(
                        "Subscribe({cid}, '{filter}') retained PFI/content_type mismatch: expected ({:?}, {:?}), got ({:?}, {:?})",
                        exp_entry.payload_format_indicator,
                        exp_entry.content_type,
                        p.properties.payload_format_indicator,
                        p.properties.content_type
                    ));
                }
            }
        }

        self.slots[idx]
            .session
            .as_mut()
            .unwrap()
            .subscriptions
            .insert(
                filter,
                ModelSub {
                    max_qos,
                    no_local,
                    retain_as_published,
                    sub_id,
                },
            );

        // Allow mesh route propagation in multi-broker mode before subsequent publishes.
        if self.broker_addrs.len() > 1 {
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }

    pub(super) async fn step_unsubscribe(&mut self, step: usize, idx: usize) {
        let existing: Vec<String> = self.slots[idx]
            .session
            .as_ref()
            .unwrap()
            .subscriptions
            .keys()
            .cloned()
            .collect();
        let filter = if !existing.is_empty() && self.rng.usize(3) != 0 {
            self.rng.choose(&existing).clone()
        } else {
            (*self.rng.choose(FILTERS)).to_string()
        };
        let existed = self.slots[idx]
            .session
            .as_ref()
            .unwrap()
            .subscriptions
            .contains_key(&filter);
        let version = self.slots[idx].live.as_ref().unwrap().wire.version;
        let cid = self.slots[idx].client_id.clone();

        self.log_step(
            step,
            format!("Unsubscribe({cid}, filter='{filter}', existed={existed})"),
        );

        let live = self.slots[idx].live.as_mut().unwrap();
        let pid = live.wire.alloc_pid();
        live.wire
            .send(&Packet::Unsubscribe(UnsubscribePacket {
                packet_id: pid,
                filters: vec![filter.clone()],
            }))
            .await;

        let (pkt, _) = match recv_until_control(live, Duration::from_secs(4), |p| {
            matches!(p, Packet::UnsubAck(_))
        })
        .await
        {
            Ok(v) => v,
            Err(e) => self.fail(format!("Unsubscribe({cid}, '{filter}') failed: {e}")),
        };

        match pkt {
            Packet::UnsubAck(ua) => {
                if ua.packet_id != pid {
                    self.fail(format!(
                        "Unsubscribe({cid}) packet_id mismatch: expected {pid}, got {}",
                        ua.packet_id
                    ));
                }
                if version == ProtocolVersion::V5 {
                    let expected_rc = if existed {
                        reason::SUCCESS
                    } else {
                        reason::NO_SUBSCRIPTION_EXISTED
                    };
                    if ua.reason_codes != vec![expected_rc] {
                        self.fail(format!(
                            "Unsubscribe({cid}, '{filter}') expected UNSUBACK [{expected_rc:#x}], got {:?}",
                            ua.reason_codes
                        ));
                    }
                }
            }
            _ => unreachable!(),
        }

        self.slots[idx]
            .session
            .as_mut()
            .unwrap()
            .subscriptions
            .remove(&filter);

        if self.broker_addrs.len() > 1 {
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
    }

    pub(super) async fn step_publish(&mut self, step: usize, idx: usize) {
        let topic = (*self.rng.choose(TOPICS)).to_string();
        let qos = self.random_qos();
        let retain = self.rng.bool();
        let seq = self.next_seq();
        // Occasionally send empty retained payload to test retained deletion.
        let payload = if retain && self.rng.usize(4) == 0 {
            Bytes::new()
        } else {
            Bytes::from(format!("seq:{seq}"))
        };
        let version = self.slots[idx].live.as_ref().unwrap().wire.version;
        let (user_properties, pfi, content_type) = if version == ProtocolVersion::V5 {
            (
                vec![("seq".into(), seq.to_string()), ("k".into(), "v".into())],
                Some(1u8),
                Some("text/plain".to_string()),
            )
        } else {
            (Vec::new(), None, None)
        };

        // Exercise v5 inbound Topic Alias binding and reuse on ~35% of v5 publishes.
        let (wire_topic, topic_alias) = if version == ProtocolVersion::V5 && self.rng.usize(3) == 0
        {
            let live = self.slots[idx].live.as_mut().unwrap();
            let existing_alias = live
                .inbound_aliases
                .iter()
                .find_map(|(&a, t)| (t == &topic).then_some(a));
            if let Some(a) = existing_alias {
                (String::new(), Some(a))
            } else {
                let a = (self.rng.usize(4) + 1) as u16;
                live.inbound_aliases.insert(a, topic.clone());
                (topic.clone(), Some(a))
            }
        } else {
            (topic.clone(), None)
        };

        let cid = self.slots[idx].client_id.clone();
        self.log_step(
            step,
            format!(
                "Publish({cid}, topic='{topic}', wire_topic='{wire_topic}', alias={topic_alias:?}, \
                 qos={qos:?}, retain={retain}, payload={payload:?})"
            ),
        );

        let live = self.slots[idx].live.as_mut().unwrap();
        let pid = (qos != QoS::AtMostOnce).then(|| live.wire.alloc_pid());
        live.wire
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos,
                retain,
                topic: wire_topic,
                packet_id: pid,
                payload: payload.clone(),
                properties: PublishProperties {
                    payload_format_indicator: pfi,
                    content_type: content_type.clone(),
                    user_properties: user_properties.clone(),
                    topic_alias,
                    ..Default::default()
                },
            }))
            .await;

        let mut pre_buffered: HashMap<usize, Vec<PublishPacket>> = HashMap::new();
        match qos {
            QoS::AtMostOnce => {
                // Give pipelined QoS 0 worker a brief moment to route/persist retained.
                tokio::time::sleep(Duration::from_millis(60)).await;
            }
            QoS::AtLeastOnce => {
                let expected_pid = pid.unwrap();
                let (ack, buf) = match recv_until_control(live, Duration::from_secs(4), |p| {
                    matches!(p, Packet::PubAck(_))
                })
                .await
                {
                    Ok(v) => v,
                    Err(e) => self.fail(format!("Publish QoS 1({cid}) failed: {e}")),
                };
                if !buf.is_empty() {
                    pre_buffered.insert(idx, buf);
                }
                match ack {
                    Packet::PubAck(a) => {
                        if a.packet_id != expected_pid
                            || (a.reason_code != reason::SUCCESS
                                && a.reason_code != reason::NO_MATCHING_SUBSCRIBERS)
                        {
                            self.fail(format!("Publish QoS 1({cid}) unexpected PUBACK: {a:?}"));
                        }
                    }
                    _ => unreachable!(),
                }
            }
            QoS::ExactlyOnce => {
                let expected_pid = pid.unwrap();
                let (rec, mut buf) = match recv_until_control(live, Duration::from_secs(4), |p| {
                    matches!(p, Packet::PubRec(_))
                })
                .await
                {
                    Ok(v) => v,
                    Err(e) => self.fail(format!("Publish QoS 2 PUBREC({cid}) failed: {e}")),
                };
                match rec {
                    Packet::PubRec(a) => {
                        if a.packet_id != expected_pid
                            || (a.reason_code != reason::SUCCESS
                                && a.reason_code != reason::NO_MATCHING_SUBSCRIBERS)
                        {
                            self.fail(format!("Publish QoS 2({cid}) unexpected PUBREC: {a:?}"));
                        }
                    }
                    _ => unreachable!(),
                }
                live.wire
                    .send(&Packet::PubRel(AckPacket {
                        packet_id: expected_pid,
                        reason_code: reason::SUCCESS,
                        reason_string: None,
                    }))
                    .await;
                let (comp, buf2) = match recv_until_control(live, Duration::from_secs(4), |p| {
                    matches!(p, Packet::PubComp(_))
                })
                .await
                {
                    Ok(v) => v,
                    Err(e) => self.fail(format!("Publish QoS 2 PUBCOMP({cid}) failed: {e}")),
                };
                buf.extend(buf2);
                if !buf.is_empty() {
                    pre_buffered.insert(idx, buf);
                }
                match comp {
                    Packet::PubComp(a) => {
                        if a.packet_id != expected_pid || a.reason_code != reason::SUCCESS {
                            self.fail(format!("Publish QoS 2({cid}) unexpected PUBCOMP: {a:?}"));
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }

        self.verify_publish_fanout(
            ExpectedPublish {
                publisher_id: &cid,
                topic: &topic,
                payload: &payload,
                pub_qos: qos,
                pub_retain: retain,
                user_properties: &user_properties,
                pfi,
                content_type: content_type.as_deref(),
            },
            pre_buffered,
        )
        .await;
    }
}

#[tokio::test]
async fn retained_no_local_excludes_only_the_current_publishers_own_entries() {
    // Seed 0xB0B0_2026, step 27: a v3.1.1 Will remains after its publisher returns as v5.
    let mut model = MbtHarness::new(0xB0B0_2026, vec![]);
    for (publisher, topic, payload) in [
        ("mbt-c0", "mbt/a/2", "will:1"),
        ("mbt-c1", "mbt/a/1", "will:2"),
        ("mbt-c1", "mbt/a", "seq:7"),
        ("mbt-c2", "mbt/a/1", "will:3"),
    ] {
        let payload_bytes = Bytes::from(payload);
        model
            .verify_publish_fanout(
                ExpectedPublish {
                    publisher_id: publisher,
                    topic,
                    payload: &payload_bytes,
                    pub_qos: QoS::AtLeastOnce,
                    pub_retain: true,
                    user_properties: &[],
                    pfi: None,
                    content_type: None,
                },
                HashMap::new(),
            )
            .await;
    }
    let replay = |filter, id, no_local| {
        model.retained_for_subscription(filter, id, no_local, QoS::AtMostOnce)
    };
    let expected = replay("mbt/#", "mbt-c0", true);
    assert_eq!(
        expected.into_keys().collect::<Vec<_>>(),
        ["mbt/a", "mbt/a/1"]
    );
    assert!(replay("mbt/a/2", "mbt-c0", true).is_empty());
    assert_eq!(replay("mbt/#", "mbt-c0", false).len(), 3);
    // The publisher of a replaced entry has no bearing on its new owner's replay.
    assert_eq!(
        replay("mbt/a/1", "mbt-c1", true)["mbt/a/1"].0.payload,
        "will:3"
    );
    assert!(replay("mbt/a/1", "mbt-c2", true).is_empty());
}

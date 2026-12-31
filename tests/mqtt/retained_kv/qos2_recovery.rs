use std::time::Duration;

use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use protocol_mqtt::codec::{
    AckPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, WillMessage, reason,
};
use protocol_mqtt::store::{Qos2InCommit, Qos2Stage};
use protocol_mqtt::will::WillStep;
use serial_test::serial;

use super::{connect_v5, unix_now_ms};
use crate::helpers::{RawMqttClient, UnifiedTestCluster, test_will};

/// Verifies QoS 2 and Retained Will crash/lost-response recovery:
/// 1. Crash after `publish_mqtt` (`Qos2Stage::Published`) before retained KV write -> retry on
///    Broker B completes the retained write WITHOUT appending a duplicate record to LakeStream.
/// 2. Lost response after retained KV commit + newer publish (or deletion) -> late retry hits
///    the partition receipt and NEVER overwrites the newer value or resurrects the deletion.
/// 3. Crash before retained KV commit + newer publish -> retry observes `Superseded` and NEVER
///    overwrites the newer value.
/// 4. Retained Will crash after KV commit before Done + newer publish -> retry
///    sweep completes cleanly without overwriting the newer retained value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn qos2_and_will_retained_crash_recovery_and_late_retry_safety() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // Pre-create topic so we can assert exact LakeStream HWM (no double append).
    let q2_topic = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("q2rec.resume")
        .await
        .unwrap();
    let _ = b2.ctx.bindings.reload().await;
    let sid = q2_topic.stream_id_for_partition(0).unwrap();

    // Connect persistent session on Broker 1 to establish epoch.
    let mut c1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    c1.send(&connect_v5("q2-recover-cli", false, 3600)).await;
    assert!(matches!(
        c1.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    let lease1 = b1
        .mqtt
        .state_store()
        .load_session("q2-recover-cli")
        .await
        .unwrap()
        .unwrap();
    let (gen1, rev1, ep1) = (
        lease1.generation,
        lease1.root_revision,
        lease1.session_epoch,
    );

    // --- Case 1: Crash after publish_mqtt (`Qos2Stage::Published`) BEFORE KV commit ---
    // Simulate: stream append happened (1 record at offset 0), KV Q row persisted at Published
    // with a prepared RetainedIntent, then Broker 1 crashed before applying retained KV!
    b1.ctx
        .publish_router
        .publish_mqtt(broker_core::publish::MqttPublishInput {
            topic: "q2rec/resume".into(),
            payload: Bytes::from_static(b"must-resume"),
            meta: MqttRecordMetadata {
                qos: 2,
                retain: true,
                publisher_client_id: Some("q2-recover-cli".into()),
                ..Default::default()
            },
        })
        .await
        .unwrap();
    assert_eq!(b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1, 1);

    let intent_resume = b1
        .mqtt
        .retained_store()
        .prepare_intent("q2rec/resume", unix_now_ms())
        .await
        .unwrap();
    b1.mqtt
        .state_store()
        .reserve_qos2_in("q2-recover-cli", gen1, rev1, ep1, 101)
        .await
        .unwrap();
    assert!(
        b1.mqtt
            .state_store()
            .commit_qos2_in(
                "q2-recover-cli",
                gen1,
                rev1,
                Qos2InCommit {
                    session_epoch: ep1,
                    packet_id: 101,
                    stream_id: sid,
                    offset: 0,
                    stage: Qos2Stage::Published,
                    retain_intent: Some(intent_resume),
                },
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        b1.mqtt
            .retained_store()
            .get("q2rec/resume")
            .await
            .unwrap()
            .is_none(),
        "precondition: retained write not yet applied"
    );

    // Reconnect client on Broker 2 and retransmit PUBLISH(dup=1, pid=101)!
    drop(c1);
    tokio::time::sleep(Duration::from_millis(80)).await;
    let mut c2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    c2.send(&connect_v5("q2-recover-cli", false, 3600)).await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => assert!(ca.session_present),
        other => panic!("expected session_present CONNACK, got {other:?}"),
    }
    c2.send(&Packet::Publish(PublishPacket {
        dup: true,
        qos: QoS::ExactlyOnce,
        retain: true,
        topic: "q2rec/resume".into(),
        packet_id: Some(101),
        payload: Bytes::from_static(b"must-resume"),
        properties: PublishProperties::default(),
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::PubRec(a)) => {
            assert_eq!(a.packet_id, 101);
            assert_eq!(a.reason_code, reason::SUCCESS);
        }
        other => panic!("expected PUBREC(SUCCESS) on resumed QoS 2, got {other:?}"),
    }
    c2.send(&Packet::PubRel(AckPacket {
        packet_id: 101,
        ..Default::default()
    }))
    .await;
    assert!(matches!(
        c2.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(_))
    ));
    // Stream still has EXACTLY 1 record (no duplicate append!), AND retained message is now present!
    assert_eq!(b2.ctx.log_manager.partition_bounds(sid).await.unwrap().1, 1);
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get("q2rec/resume")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"must-resume"
    );

    // --- Case 2: Lost reply AFTER retained KV commit + newer publish & deletion ---
    let lease2 = b2
        .mqtt
        .state_store()
        .load_session("q2-recover-cli")
        .await
        .unwrap()
        .unwrap();
    let (gen2, rev2, ep2) = (
        lease2.generation,
        lease2.root_revision,
        lease2.session_epoch,
    );

    for (pid, topic, delete_after) in [
        (102u16, "q2rec/no-overwrite", false),
        (103u16, "q2rec/no-resurrect", true),
    ] {
        let ts = unix_now_ms();
        let intent = b1
            .mqtt
            .retained_store()
            .prepare_intent(topic, ts)
            .await
            .unwrap();
        let meta = MqttRecordMetadata {
            qos: 2,
            retain: true,
            publisher_client_id: Some("q2-recover-cli".into()),
            ..Default::default()
        };
        b1.mqtt
            .retained_store()
            .apply_intent(
                topic,
                Bytes::from_static(b"stale-v1"),
                meta.clone(),
                &intent,
            )
            .await
            .unwrap();
        // Leave KV Q row at `Published` (simulating crash after KV commit before `Completed`/PUBREC).
        b2.mqtt
            .state_store()
            .reserve_qos2_in("q2-recover-cli", gen2, rev2, ep2, pid)
            .await
            .unwrap();
        b2.mqtt
            .state_store()
            .commit_qos2_in(
                "q2-recover-cli",
                gen2,
                rev2,
                Qos2InCommit {
                    session_epoch: ep2,
                    packet_id: pid,
                    stream_id: StreamId(0),
                    offset: 0,
                    stage: Qos2Stage::Published,
                    retain_intent: Some(intent),
                },
            )
            .await
            .unwrap();

        // Another publisher updates or deletes the topic before the late retry arrives.
        let newer_payload = if delete_after {
            Bytes::new()
        } else {
            Bytes::from_static(b"newer-v2")
        };
        b2.mqtt
            .retained_store()
            .put_or_delete(topic, newer_payload, meta)
            .await
            .unwrap();

        // Late retry arrives with `stale-v1`!
        c2.send(&Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: topic.into(),
            packet_id: Some(pid),
            payload: Bytes::from_static(b"stale-v1"),
            properties: PublishProperties::default(),
        }))
        .await;
        match c2.recv(Duration::from_secs(3)).await {
            Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::SUCCESS),
            other => panic!("expected PUBREC(SUCCESS) on late retry, got {other:?}"),
        }
        c2.send(&Packet::PubRel(AckPacket {
            packet_id: pid,
            ..Default::default()
        }))
        .await;
        assert!(matches!(
            c2.recv(Duration::from_secs(3)).await,
            Some(Packet::PubComp(_))
        ));

        let cur = b1.mqtt.retained_store().get(topic).await.unwrap();
        if delete_after {
            assert!(
                cur.is_none(),
                "late QoS 2 retry must NEVER resurrect a deleted retained topic"
            );
        } else {
            assert_eq!(
                cur.unwrap().payload.as_ref(),
                b"newer-v2",
                "late QoS 2 retry must NEVER overwrite a newer retained value"
            );
        }
    }

    // --- Case 3: Crash BEFORE KV commit + newer publish -> Superseded preserves newer value ---
    let intent_pre_kv = b1
        .mqtt
        .retained_store()
        .prepare_intent("q2rec/pre-kv-superseded", unix_now_ms())
        .await
        .unwrap();
    b2.mqtt
        .state_store()
        .reserve_qos2_in("q2-recover-cli", gen2, rev2, ep2, 104)
        .await
        .unwrap();
    b2.mqtt
        .state_store()
        .commit_qos2_in(
            "q2-recover-cli",
            gen2,
            rev2,
            Qos2InCommit {
                session_epoch: ep2,
                packet_id: 104,
                stream_id: StreamId(0),
                offset: 0,
                stage: Qos2Stage::Published,
                retain_intent: Some(intent_pre_kv),
            },
        )
        .await
        .unwrap();
    b2.mqtt
        .retained_store()
        .put_or_delete(
            "q2rec/pre-kv-superseded",
            Bytes::from_static(b"winner-v2"),
            MqttRecordMetadata {
                qos: 1,
                retain: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    c2.send(&Packet::Publish(PublishPacket {
        dup: true,
        qos: QoS::ExactlyOnce,
        retain: true,
        topic: "q2rec/pre-kv-superseded".into(),
        packet_id: Some(104),
        payload: Bytes::from_static(b"old-uncommitted"),
        properties: PublishProperties::default(),
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::SUCCESS),
        other => panic!("expected PUBREC(SUCCESS) on superseded retry, got {other:?}"),
    }
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get("q2rec/pre-kv-superseded")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"winner-v2"
    );

    // --- Case 4: Retained Will crash after KV commit + newer publish -> retry does not clobber ---
    let will_sid = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("will.retained-race")
        .await
        .unwrap()
        .stream_id_for_partition(0)
        .unwrap();
    b2.ctx.bindings.reload().await.unwrap();
    let client_id = "ret-will-crash";
    let topic = "will/retained-race";
    let will_cli = RawMqttClient::connect_will(
        b1.mqtt_addr(),
        client_id,
        WillMessage {
            retain: true,
            ..test_will(topic, b"will-v1")
        },
    )
    .await;
    let id = b1.armed_will(client_id).await;
    b1.mqtt
        .will_coordinator()
        .arm_fail_after_retained(usize::MAX);
    b2.mqtt
        .will_coordinator()
        .arm_fail_after_retained(usize::MAX);
    drop(will_cli);
    let pair = b2.wait_will_step(client_id, id, WillStep::Routed).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(value) = b2.mqtt.retained_store().get(topic).await.unwrap() {
                assert_eq!(value.payload.as_ref(), b"will-v1");
                assert_eq!(Some(value.timestamp_ms), pair.progress.publish_ms);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        b1.ctx
            .log_manager
            .partition_bounds(will_sid)
            .await
            .unwrap()
            .1,
        1
    );

    // Newer retained value published on Broker 2 while Will row is still awaiting retry!
    b2.mqtt
        .retained_store()
        .put_or_delete(
            "will/retained-race",
            Bytes::from_static(b"after-will-v2"),
            MqttRecordMetadata {
                qos: 1,
                retain: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

    // The expired claim can be resumed, but Routed excludes a second append.
    b1.mqtt.will_coordinator().arm_fail_after_retained(0);
    b2.mqtt.will_coordinator().arm_fail_after_retained(0);
    b2.wait_will_removed(client_id, id).await;
    assert_eq!(
        b2.ctx
            .log_manager
            .partition_bounds(will_sid)
            .await
            .unwrap()
            .1,
        1
    );
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get("will/retained-race")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"after-will-v2"
    );

    // Sanity check: the 6 legacy SQL session/child tables are gone, and only packet 104
    // (without PUBREL) remains in KV NS_SESSION.
    for removed in [
        "broker_mqtt_session",
        "broker_mqtt_subscription",
        "broker_mqtt_cursor",
        "broker_mqtt_filter_floor",
        "broker_mqtt_inflight",
        "broker_mqtt_qos2_in",
    ] {
        let found: Option<String> = sqlx::query_scalar(
            "SELECT TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
        )
        .bind(removed)
        .fetch_optional(b1.ctx.store.pool())
        .await
        .unwrap();
        assert!(
            found.is_none(),
            "removed SQL table {removed} must not exist"
        );
    }
    assert!(
        b1.mqtt
            .state_store()
            .get_qos2_in("q2-recover-cli", gen2, 104)
            .await
            .unwrap()
            .is_some(),
        "only packet 104 (without PUBREL) should remain in KV"
    );
    for completed in [101u16, 102, 103] {
        assert!(
            b1.mqtt
                .state_store()
                .get_qos2_in("q2-recover-cli", gen2, completed)
                .await
                .unwrap()
                .is_none()
        );
    }

    cluster.stop().await;
}

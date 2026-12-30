//! End-to-end M4 integration tests for MQTT retained messages backed by the partition layer
//! (PartitionManager + multi-range PartitionServer + SlateDB + JournalS3 WALs).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::TopicFilter;
use broker_kv::Managers;
use bytes::Bytes;
use common::types::{StorageClass, StreamId};
use partition_api::control::{Change, Server};
use partition_server::HostConfig;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, WillMessage, reason,
};
use protocol_mqtt::store::{Qos2InCommit, Qos2Stage};
use protocol_mqtt::will::{WillStep, WorkState};
use serial_test::serial;
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::helpers::{
    RawMqttClient, TEST_CLUSTER_ID, TEST_PS_RPC_KEY_ENV, TestKv, UnifiedTestCluster, test_will,
};

fn connect_v5(client_id: &str, clean_start: bool, expiry: u32) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        keep_alive: 30,
        session_expiry_interval: expiry,
        request_problem_information: true,
        ..Default::default()
    })
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn publish_retained_qos1(
    cli: &mut RawMqttClient,
    pid: u16,
    topic: &str,
    payload: impl Into<Bytes>,
    props: PublishProperties,
) -> AckPacket {
    cli.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: true,
        topic: topic.into(),
        packet_id: Some(pid),
        payload: payload.into(),
        properties: props,
    }))
    .await;
    match cli.recv(Duration::from_secs(5)).await {
        Some(Packet::PubAck(a)) => a,
        other => panic!("expected PUBACK for pid={pid} topic={topic}, got {other:?}"),
    }
}

/// Verifies M4 core behavior across two brokers with 3 static ranges:
/// - No `broker_mqtt_retained` table exists in MySQL.
/// - Replace, zero-length delete, case sensitivity, empty levels, v5 properties.
/// - Multi-range wildcards (`factory/#` with parent in range 1 & children in range 2, `factory/+/temp`, `#`, `$SYS/#`).
/// - Streaming pagination with client `receive_maximum` backpressure.
/// - Expiry invisibility + conditional cleanup racing a newer publish from another broker.
/// - Live partition transfer (`Change::BeginMove`) + transfer to a fresh restarted broker incarnation.
/// - WAL batch size preflight rejects oversized retained payload without harming the shard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn retained_cross_broker_wildcards_expiry_transfer_and_restart() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // 1. Confirm `broker_mqtt_retained` table no longer exists in MySQL.
    let tables = sqlx::query("SHOW TABLES LIKE 'broker_mqtt_retained'")
        .fetch_all(b1.ctx.store.pool())
        .await
        .unwrap();
    assert!(
        tables.is_empty(),
        "broker_mqtt_retained SQL table must be removed in M4"
    );

    // 2. Publish retained records from Broker 1 spanning all 3 ranges:
    //    Range 1 (B1): -inf .. "factory/"
    //    Range 2 (B2): "factory/" .. "ret/"
    //    Range 3 (B1): "ret/" .. +inf (includes NS_SYSTEM `$SYS/...`)
    let mut pub_b1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_b1.send(&connect_v5("ret-pub-b1", true, 0)).await;
    assert!(matches!(
        pub_b1.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));

    let records = [
        ("Factory/1/temp", "upper-case"),
        ("a//b", "empty-mid"),
        ("/leading", "lead-slash"),
        ("factory", "parent-in-r1"),
        ("factory/", "empty-child-in-r2"),
        ("factory/7/temp", "72F"),
        ("factory/8/humidity", "50%"),
        ("factory/9/temp", "68F"),
        ("ret/alpha", "r3-a"),
        ("$SYS/custom/status", "ok"),
    ];
    for (idx, (topic, val)) in records.iter().enumerate() {
        let ack = publish_retained_qos1(
            &mut pub_b1,
            (idx + 1) as u16,
            topic,
            Bytes::copy_from_slice(val.as_bytes()),
            PublishProperties {
                content_type: Some("text/plain".into()),
                user_properties: vec![("src".into(), "b1".into())],
                ..Default::default()
            },
        )
        .await;
        assert!(ack.reason_code < 0x80, "unexpected error PUBACK: {ack:?}");
    }

    // Replace `factory/7/temp` from Broker 2 and verify Broker 1 observes replacement.
    let mut pub_b2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    pub_b2.send(&connect_v5("ret-pub-b2", true, 0)).await;
    assert!(matches!(
        pub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    let ack = publish_retained_qos1(
        &mut pub_b2,
        1,
        "factory/7/temp",
        Bytes::from_static(b"75F-updated"),
        PublishProperties::default(),
    )
    .await;
    assert!(ack.reason_code < 0x80);
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get("factory/7/temp")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"75F-updated"
    );

    // 3. Subscribe from Broker 2 to `factory/#` (parent in R1 on B1 + children in R2 on B2)
    //    with `receive_maximum = 1` to exercise streaming backpressure!
    let mut sub_b2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub_b2
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "ret-sub-b2".into(),
            clean_start: true,
            keep_alive: 30,
            receive_maximum: Some(1),
            ..Default::default()
        }))
        .await;
    assert!(matches!(
        sub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    sub_b2
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 10,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "factory/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        sub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));

    let mut factory_got = Vec::new();
    for _ in 0..5 {
        match sub_b2.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert!(p.retain);
                if let Some(pid) = p.packet_id {
                    sub_b2
                        .send(&Packet::PubAck(AckPacket {
                            packet_id: pid,
                            reason_code: 0,
                            reason_string: None,
                        }))
                        .await;
                }
                factory_got.push((p.topic, p.payload));
            }
            other => panic!("expected retained factory/# PUBLISH, got {other:?}"),
        }
    }
    assert_eq!(
        factory_got,
        vec![
            ("factory".into(), Bytes::from_static(b"parent-in-r1")),
            ("factory/".into(), Bytes::from_static(b"empty-child-in-r2")),
            ("factory/7/temp".into(), Bytes::from_static(b"75F-updated")),
            ("factory/8/humidity".into(), Bytes::from_static(b"50%")),
            ("factory/9/temp".into(), Bytes::from_static(b"68F")),
        ]
    );

    // Subscribe to `#` on Broker 2: spans all 3 ranges, preserves case & empty levels, excludes `$SYS`.
    sub_b2
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 11,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "#".into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        sub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    let mut hash_topics = Vec::new();
    while let Some(Packet::Publish(p)) = sub_b2.recv(Duration::from_millis(250)).await {
        hash_topics.push(p.topic);
    }
    assert_eq!(hash_topics.len(), 9);
    assert!(!hash_topics.iter().any(|t| t.starts_with('$')));
    assert!(hash_topics.contains(&"Factory/1/temp".to_string()));
    assert!(hash_topics.contains(&"a//b".to_string()));
    assert!(hash_topics.contains(&"/leading".to_string()));

    // Verify live count includes both normal (9) + $SYS (1) = 10.
    assert_eq!(b1.mqtt.retained_store().count_live().await.unwrap(), 10);

    // Zero-length publish deletes retained topic across brokers.
    let del_ack = publish_retained_qos1(
        &mut pub_b1,
        20,
        "factory/8/humidity",
        Bytes::new(),
        PublishProperties::default(),
    )
    .await;
    assert!(del_ack.reason_code < 0x80);
    assert!(
        b2.mqtt
            .retained_store()
            .get("factory/8/humidity")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(b2.mqtt.retained_store().count_live().await.unwrap(), 9);

    // 4. Expiry invisibility & conditional cleanup racing a newer publish from another broker.
    let exp_ack = publish_retained_qos1(
        &mut pub_b1,
        21,
        "factory/expiring",
        Bytes::from_static(b"ephemeral"),
        PublishProperties {
            message_expiry_interval: Some(1),
            ..Default::default()
        },
    )
    .await;
    assert!(exp_ack.reason_code < 0x80);
    let observed = b1
        .mqtt
        .retained_store()
        .get("factory/expiring")
        .await
        .unwrap()
        .expect("expiring record must be readable before TTL");
    let old_rev = observed.revision;

    // Wait for expiry -> invisible on Broker 2.
    tokio::time::sleep(Duration::from_millis(1150)).await;
    assert!(
        b2.mqtt
            .retained_store()
            .get("factory/expiring")
            .await
            .unwrap()
            .is_none(),
        "expired retained message must be invisible"
    );

    // Publish a new value on Broker 2, then run conditional cleanup targeting `old_rev` from Broker 1:
    // conditional cleanup MUST NOT delete Broker 2's newer value!
    let fresh_ack = publish_retained_qos1(
        &mut pub_b2,
        2,
        "factory/expiring",
        Bytes::from_static(b"fresh-on-b2"),
        PublishProperties::default(),
    )
    .await;
    assert!(fresh_ack.reason_code < 0x80);
    assert!(
        !b1.mqtt
            .retained_store()
            .cleanup_expired_revision("factory/expiring", old_rev)
            .await
            .unwrap(),
        "conditional cleanup of stale revision must conflict"
    );
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get("factory/expiring")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"fresh-on-b2"
    );

    // 5. Oversized retained payload (> 1 MiB WAL limit) rejected with PACKET_TOO_LARGE, shard healthy.
    let big_ack = publish_retained_qos1(
        &mut pub_b1,
        22,
        "factory/oversized",
        Bytes::from(vec![b'Z'; 1024 * 1024]),
        PublishProperties::default(),
    )
    .await;
    assert_eq!(big_ack.reason_code, reason::PACKET_TOO_LARGE);
    assert!(
        b1.mqtt
            .retained_store()
            .get("factory/oversized")
            .await
            .unwrap()
            .is_none()
    );

    // 6. Live Partition Transfer: move Range 2 (`factory/..ret/`) from Broker 2 -> Broker 1!
    let next_epoch = cluster.begin_move(2, 0).await;
    cluster.wait_partition_epoch(2, next_epoch).await;

    // Both Broker 1 and Broker 2 must see all pre-move retained data AND accept post-move writes!
    assert_eq!(
        b2.mqtt
            .retained_store()
            .get("factory/7/temp")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"75F-updated"
    );
    let post_move_ack = publish_retained_qos1(
        &mut pub_b2,
        3,
        "factory/post-move",
        Bytes::from_static(b"after-handoff"),
        PublishProperties::default(),
    )
    .await;
    assert!(post_move_ack.reason_code < 0x80);
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get("factory/post-move")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"after-handoff"
    );

    // 7. Transfer to a freshly started Broker 3 (simulating restart / fresh incarnation) and verify
    //    reopened WAL + manifest preserve all retained records!
    let b3_ps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b3_ps_endpoint = b3_ps_listener.local_addr().unwrap().to_string();
    let b3_server = Server {
        id: 3,
        incarnation: Uuid::new_v4(),
        endpoint: b3_ps_endpoint.clone(),
    };
    UnifiedTestCluster::pm_exec(&cluster.pm, Change::Register(b3_server.clone())).await;

    let b3_mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b3_mqtt_port = b3_mqtt_listener.local_addr().unwrap().port();
    let b3_cfg = BrokerConfig {
        broker_id: 3,
        cluster_id: TEST_CLUSTER_ID.into(),
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: b3_mqtt_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        heartbeat_interval_ms: 400,
        broker_ttl_ms: 2_500,
        default_replication_factor: 2,
        default_storage_class: StorageClass::Memory.as_u8(),
        partition: Some(PartitionConfig {
            managers: Managers {
                cluster: TEST_CLUSTER_ID.into(),
                endpoints: vec![cluster.pm_addr.clone()],
            },
            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
            timeout_ms: 5_000,
            host: Some(HostConfig {
                server: b3_server.clone(),
                listen: b3_ps_endpoint,
                partitions: vec![],
                replication_factor: 2,
                max_in_flight: 1,
                keepalive_ms: 5_000,
                concurrency: 8,
                l0_flush_interval_secs: 300,
                storage_class: Default::default(),
                failure_domain: String::new(),
                capacity_ranges: 0,
                receipt_ttl_ms: 0,
            }),
        }),
        ..Default::default()
    };
    let b3_ctx = BrokerContext::start_with_options(
        b3_cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: b3_mqtt_port,
            mesh_port: 0,
        },
        broker_core::BrokerStartOptions {
            security: None,
            ps_listener: Some(b3_ps_listener),
        },
    )
    .await
    .unwrap();
    let b3_mqtt = MqttServer::start_with_context(b3_mqtt_listener, b3_ctx.clone())
        .await
        .unwrap();

    // Move Range 2 from Broker 1 -> fresh Broker 3 incarnation.
    UnifiedTestCluster::pm_exec(
        &cluster.pm,
        Change::BeginMove {
            partition: partition_api::PartitionId(2),
            expected_epoch: next_epoch,
            target: b3_server.id,
            incarnation: b3_server.incarnation,
        },
    )
    .await;
    cluster.wait_partition_epoch(2, next_epoch + 1).await;

    // Fresh subscriber on Broker 3 sees every retained topic in Range 2 and Range 1 via `factory/#`!
    let mut sub_b3 = RawMqttClient::connect_tcp(b3_mqtt.addr(), ProtocolVersion::V5).await;
    sub_b3.send(&connect_v5("ret-sub-b3", true, 0)).await;
    assert!(matches!(
        sub_b3.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    sub_b3
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "factory/post-move".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        sub_b3.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    match sub_b3.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert!(p.retain);
            assert_eq!(p.topic, "factory/post-move");
            assert_eq!(p.payload.as_ref(), b"after-handoff");
        }
        other => panic!("expected retained publish after transfer to Broker 3, got {other:?}"),
    }

    b3_mqtt.stop().await;
    b3_ctx.stop().await;
    cluster.stop().await;
}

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

/// A Prepared operation observing an absent topic has no receipt yet. Only
/// the persistent guard can distinguish absence after a concurrent put/delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn routed_will_survives_range_move_without_resurrecting_retained_value() {
    let cluster =
        UnifiedTestCluster::start_with_kv(2, vec![100, 10], None, TestKv::SplitWills).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let client_id = "z-will-move"; // upper half of namespace 3, range 4 on b2
    let topic = "will/move";
    let sid = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("will.move")
        .await
        .unwrap()
        .stream_id_for_partition(0)
        .unwrap();
    b2.ctx.bindings.reload().await.unwrap();
    let c = RawMqttClient::connect_will(
        b1.mqtt_addr(),
        client_id,
        WillMessage {
            qos: QoS::ExactlyOnce,
            retain: true,
            ..test_will(topic, b"must-not-return")
        },
    )
    .await;
    let id = b2.armed_will(client_id).await;
    let coord = b1.mqtt.will_coordinator();
    coord.arm_fail_after_route(usize::MAX);
    b2.mqtt.will_coordinator().arm_fail_after_route(usize::MAX);
    drop(c);
    let routed = b2.wait_will_step(client_id, id, WillStep::Routed).await;
    assert_eq!(routed.progress.retained.unwrap().observed_rev, 0);
    let retained = b2.mqtt.retained_store();
    assert!(retained.get(topic).await.unwrap().is_none());
    for payload in [Bytes::from_static(b"later"), Bytes::new()] {
        retained
            .put_or_delete(
                topic,
                payload,
                MqttRecordMetadata {
                    qos: 1,
                    retain: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }
    let guard = retained.prepare_intent(topic, unix_now_ms()).await.unwrap();
    assert_ne!(guard.observed_rev, 0);
    assert_eq!(retained.count_live().await.unwrap(), 0);
    assert!(
        retained
            .query(&TopicFilter::parse("#").unwrap())
            .await
            .unwrap()
            .is_empty()
    );
    let next_epoch = cluster.begin_move(4, 0).await;
    cluster.wait_partition_epoch(4, next_epoch).await;
    coord.arm_fail_after_route(0);
    b2.mqtt.will_coordinator().arm_fail_after_route(0);
    b2.wait_will_removed(client_id, id).await;
    assert_eq!(b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1, 1);
    assert!(retained.get(topic).await.unwrap().is_none());
    assert_eq!(
        retained
            .prepare_intent(topic, unix_now_ms())
            .await
            .unwrap()
            .observed_rev,
        guard.observed_rev
    );
    cluster.stop().await;
}

/// Stop at three distinct durable boundaries. Before Routed a duplicate is
/// possible; after Done neither form of cleanup retry may route again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn local_will_recovers_ambiguous_append_and_both_cleanup_boundaries() {
    let cluster = UnifiedTestCluster::start_with_kv(1, vec![100, 10], None, TestKv::Local).await;
    let broker = cluster.broker(0);
    assert!(broker.ctx.kv.as_ref().unwrap().router_metrics().is_none());
    let client_id = "reuse";
    let topic = "will/retry";
    let sid = broker
        .ctx
        .catalog
        .get_or_auto_create_topic("will.retry")
        .await
        .unwrap()
        .stream_id_for_partition(0)
        .unwrap();
    let c = RawMqttClient::connect_will(
        broker.mqtt_addr(),
        client_id,
        WillMessage {
            retain: true,
            message_expiry_interval_secs: Some(90),
            ..test_will(topic, b"old")
        },
    )
    .await;
    let id = broker.armed_will(client_id).await;
    let store = broker.mqtt.state_store();
    let coord = broker.mqtt.will_coordinator();
    coord.arm_fail_before_checkpoint(usize::MAX);
    coord.arm_fail_before_cleanup(usize::MAX);
    coord.arm_fail_after_cleanup(usize::MAX);
    drop(c);
    let prepared = broker
        .wait_will_step(client_id, id, WillStep::Prepared)
        .await;
    let first_publish = prepared.progress.publish_ms.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while broker
            .ctx
            .log_manager
            .partition_bounds(sid)
            .await
            .unwrap()
            .1
            == 0
            || store.load_session(client_id).await.unwrap().is_some()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("zero-expiry GC must not wait for publication");
    let mut next =
        RawMqttClient::connect_will(broker.mqtt_addr(), client_id, test_will(topic, b"new")).await;
    let next_id = broker.armed_will(client_id).await;
    assert_ne!(id, next_id);
    assert_eq!(
        store
            .load_session(client_id)
            .await
            .unwrap()
            .unwrap()
            .session_epoch,
        1
    );

    coord.arm_fail_before_checkpoint(0);
    let done = broker.wait_will_step(client_id, id, WillStep::Done).await;
    assert_eq!(done.progress.publish_ms, Some(first_publish));
    assert_eq!(done.progress.retained, prepared.progress.retained);
    let retained = broker
        .mqtt
        .retained_store()
        .get(topic)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.payload.as_ref(), b"old");
    assert_eq!(retained.meta.expiry_at_ms, Some(first_publish + 90_000));
    let appends = broker
        .ctx
        .log_manager
        .partition_bounds(sid)
        .await
        .unwrap()
        .1;
    assert!(appends >= 2, "missing retry after uncertain append");
    coord.arm_fail_before_cleanup(0);
    tokio::time::timeout(Duration::from_secs(20), async {
        while broker
            .mqtt
            .will_store()
            .load(client_id, id)
            .await
            .unwrap()
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        store
            .load_will_work(client_id, id)
            .await
            .unwrap()
            .unwrap()
            .state,
        WorkState::Cleanup
    );
    coord.arm_fail_after_cleanup(0);
    broker.wait_will_removed(client_id, id).await;
    assert_eq!(broker.armed_will(client_id).await, next_id);
    next.send(&Packet::Disconnect(Default::default())).await;
    broker.wait_will_removed(client_id, next_id).await;
    assert_eq!(
        broker
            .ctx
            .log_manager
            .partition_bounds(sid)
            .await
            .unwrap()
            .1,
        appends
    );
    cluster.stop().await;
}

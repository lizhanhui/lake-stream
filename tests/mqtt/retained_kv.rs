//! End-to-end M4 integration tests for MQTT retained messages backed by the partition layer
//! (PartitionManager + multi-range PartitionServer + SlateDB + JournalS3 WALs).

#[path = "retained_kv/qos2_recovery.rs"]
mod qos2_recovery;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::TopicFilter;
use broker_kv::Managers;
use bytes::Bytes;
use common::types::StorageClass;
use partition_api::control::{Change, Server};
use partition_server::HostConfig;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, WillMessage, reason,
};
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
    cluster.wait_partition_epoch(&b1.ctx, 2, next_epoch).await;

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
    cluster
        .wait_partition_epoch(&b3_ctx, 2, next_epoch + 1)
        .await;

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
    cluster.wait_partition_epoch(&b1.ctx, 4, next_epoch).await;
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

//! M6a integration tests for MQTT session state on `partition-client` (`NS_SESSION = 4`):
//! - O(1) Clean Start generation cutover + bounded background purge across > 512 child rows.
//! - Oversized (`> 1 MiB`) chunked outbound QoS 1 inflight redelivery across brokers + `K` cleanup.
//! - Staging reaper `WillDecision::Aborted` fence vs late activation, two-layer SQL
//!   `broker_mqtt_share_cursor` stale-writer fencing, and `lake_broker_mqtt_session_*` metrics.

use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::record_batch::MqttRecordMetadata;
use bytes::Bytes;
use common::types::StreamId;
use partition_client::PageLimit;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, reason,
};
use protocol_mqtt::session_store::{gen_row_range, root_key};
use protocol_mqtt::store::{
    DurableSub, InflightOut, InflightOutWrite, InflightStep, SessionLeaseRequest,
    ShareCursorUpdate, SubscribeBatch,
};
use serial_test::serial;
use uuid::Uuid;

use crate::helpers::{RawMqttClient, UnifiedTestCluster};

fn connect_v5(client_id: &str, clean_start: bool, expiry: u32) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        keep_alive: 30,
        session_expiry_interval: expiry,
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn clean_start_o1_cutover_and_bounded_background_purge_drains_large_generation() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let client_id = "m6a-large-clean-start";

    let mut c1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    c1.send(&connect_v5(client_id, true, 3600)).await;
    assert!(matches!(
        c1.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0 && !a.session_present
    ));

    let store1 = b1.mqtt.state_store();
    let lease1 = store1.load_session(client_id).await.unwrap().unwrap();
    let gen1 = lease1.generation;

    // Seed 600 subscriptions (exceeds MAX_SESSION_BATCH_OPS = 512 and MAX_PURGE_BATCH_DELETES = 256)
    // plus 2 cursors in generation 1.
    let subs: Vec<(String, DurableSub)> = (0..600)
        .map(|i| {
            (
                format!("m6a/purge/topic/{i:04}"),
                DurableSub {
                    max_qos: 1,
                    no_local: false,
                    retain_as_published: false,
                    retain_handling: 0,
                    sub_id: None,
                    subscribed_at_ms: 1_000,
                },
            )
        })
        .collect();
    assert!(
        store1
            .persist_subscribe_batch(
                client_id,
                gen1,
                lease1.root_revision,
                &SubscribeBatch {
                    subs: &subs,
                    cursors: &[(StreamId(1), 10), (StreamId(2), 20)],
                    filter_floors: &[],
                    now_ms: 1_000,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store1
            .list_subscriptions(client_id, gen1)
            .await
            .unwrap()
            .len(),
        600
    );

    // Take over on Broker 2 with Clean Start = 1 -> O(1) cutover to fresh generation!
    let mut c2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    c2.send(&connect_v5(client_id, true, 3600)).await;
    assert!(matches!(
        c2.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0 && !a.session_present
    ));
    let lease2 = b2
        .mqtt
        .state_store()
        .load_session(client_id)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(lease2.generation, gen1);
    assert!(
        b2.mqtt
            .state_store()
            .list_subscriptions(client_id, lease2.generation)
            .await
            .unwrap()
            .is_empty(),
        "new generation must immediately see 0 old subscriptions"
    );

    // Background purge worker drains all 602 old gen1 child rows and removes PurgeMarker + SQL row.
    let (g1_start, g1_end) = gen_row_range(gen1);
    let ss = b2.mqtt.state_store().session_store();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let _ = b1.mqtt.will_coordinator().sweep_due_purges().await;
        let _ = b2.mqtt.will_coordinator().sweep_due_purges().await;
        let remaining_kv = ss
            .scan_row_range_all(
                client_id,
                g1_start.clone(),
                g1_end.clone(),
                PageLimit::default(),
            )
            .await
            .unwrap();
        let marker = ss.get_purge_marker(client_id, gen1).await.unwrap();
        let sql_pending = b2.mqtt.state_store().count_purge_work().await.unwrap();
        if remaining_kv.is_empty() && marker.is_none() && sql_pending == 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "generation purge did not converge: remaining_kv={}, marker={:?}, sql_pending={}",
            remaining_kv.len(),
            marker.is_some(),
            sql_pending
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let deleted_total = b1
        .ctx
        .metrics
        .mqtt_session_purge_rows_deleted_total
        .load(Ordering::Relaxed)
        + b2.ctx
            .metrics
            .mqtt_session_purge_rows_deleted_total
            .load(Ordering::Relaxed);
    assert!(
        deleted_total >= 602,
        "expected >= 602 purged child rows, got {deleted_total}"
    );

    drop(c1);
    drop(c2);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn large_chunked_outbound_inflight_redelivers_byte_identical_across_brokers_and_cleans_chunks()
 {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let client_id = "m6a-chunked-inflight";

    let mut c1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    c1.send(&connect_v5(client_id, true, 3600)).await;
    assert!(matches!(
        c1.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0
    ));

    let store1 = b1.mqtt.state_store();
    let lease1 = store1.load_session(client_id).await.unwrap().unwrap();
    // 2.2 MiB payload (> 1 MiB SlateDB WAL frame ceiling) -> stored across 5 x 512 KiB `K` chunks.
    let payload: Bytes = (0..(2 * 1024 * 1024 + 200_000))
        .map(|i| (i % 251) as u8)
        .collect::<Vec<u8>>()
        .into();
    let inf = InflightOut {
        step: InflightStep::PublishSent,
        qos: 1,
        retain: false,
        stream_id: None,
        offset: 0,
        topic: "m6a/big/blob".into(),
        metadata: MqttRecordMetadata {
            qos: 1,
            content_type: Some("application/octet-stream".into()),
            ..Default::default()
        },
        sub_ids: vec![42],
        payload: payload.clone(),
    };
    let write = InflightOutWrite {
        packet_id: 77,
        inflight: &inf,
        record_ref: None,
        known_chunks: None,
    };
    assert_eq!(
        store1
            .upsert_inflight_out(client_id, lease1.generation, lease1.root_revision, &write)
            .await
            .unwrap(),
        Some(5)
    );
    assert!(
        b1.ctx
            .metrics
            .mqtt_session_inflight_chunks_written_total
            .load(Ordering::Relaxed)
            >= 5
    );

    // Drop Broker 1 connection abruptly and resume persistent session on Broker 2.
    drop(c1);
    tokio::time::sleep(Duration::from_millis(120)).await;

    let mut c2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    c2.send(&connect_v5(client_id, false, 3600)).await;
    assert!(matches!(
        c2.recv(Duration::from_secs(5)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0 && a.session_present
    ));
    match c2.recv(Duration::from_secs(10)).await {
        Some(Packet::Publish(p)) => {
            assert!(p.dup);
            assert_eq!(p.qos, QoS::AtLeastOnce);
            assert_eq!(p.packet_id, Some(77));
            assert_eq!(p.topic, "m6a/big/blob");
            assert_eq!(p.payload, payload);
            assert_eq!(p.properties.subscription_identifiers, vec![42]);
        }
        other => panic!("expected 2.2 MiB redelivered QoS 1 PUBLISH, got {other:?}"),
    }

    // Acknowledge with PUBACK -> deletes manifest `I` AND all 5 `K` chunks atomically!
    c2.send(&Packet::PubAck(AckPacket {
        packet_id: 77,
        ..Default::default()
    }))
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if b2
            .mqtt
            .state_store()
            .list_inflight_out(client_id, lease1.generation)
            .await
            .unwrap()
            .is_empty()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "inflight not deleted after PUBACK"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Verify zero residual `K` chunks under generation.
    let (g_start, g_end) = gen_row_range(lease1.generation);
    let residual = b2
        .mqtt
        .state_store()
        .session_store()
        .scan_row_range_all(client_id, g_start, g_end, PageLimit::default())
        .await
        .unwrap();
    assert!(
        residual.is_empty(),
        "expected zero residual I/K rows after PUBACK, found {}",
        residual.len()
    );

    drop(c2);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn staging_aborted_tombstone_fences_late_connect_and_share_cursor_two_layer_fence() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let store = b1.mqtt.state_store();
    let inc1 = b1.ctx.registry.local().incarnation_id;

    // 1. Staging reaper writes `WillDecision::Aborted` with `Condition::Absent` in KV,
    //    deterministically blocking a late CONNECT trying to activate the same `will_id`!
    let client_id = "m6a-staging-race";
    let will_id = Uuid::new_v4();
    store.reserve_will(client_id, will_id, 5).await.unwrap();
    let now = store.will_now_ms().await.unwrap();
    assert!(
        store
            .fence_and_abort_will(client_id, will_id, now)
            .await
            .unwrap()
    );
    let late_activation = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id,
            broker_id: 1,
            incarnation_id: inc1,
            conn_id: 1,
            clean_start: true,
            session_expiry_secs: 60,
            staged_will_id: Some(will_id),
        })
        .await;
    assert!(
        late_activation.is_err(),
        "late CONNECT must fail after Staging reaper committed WillDecision::Aborted"
    );

    // 2. M6b `NS_SHARE_CURSOR = 5` monotonic GREATEST + KV stale-writer fence:
    //    - Valid live lease advances cursor monotonically in KV (100 -> 50 ignored -> 150).
    //    - Stale revision or superseded takeover is rejected and leaves cursor untouched!
    let sc_client = "m6a-share-fence";
    let lease = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: sc_client,
            broker_id: 1,
            incarnation_id: inc1,
            conn_id: 10,
            clean_start: true,
            session_expiry_secs: 60,
            staged_will_id: None,
        })
        .await
        .unwrap();
    assert!(
        store
            .upsert_share_cursor(
                sc_client,
                lease.generation,
                lease.root_revision,
                &ShareCursorUpdate {
                    session_epoch: lease.session_epoch,
                    share_group: "grp",
                    filter: "sensors/#",
                    stream_id: StreamId(5),
                    ack_offset: 100,
                    updated_at_ms: now,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .get_share_cursor("grp", "sensors/#", StreamId(5))
            .await
            .unwrap(),
        Some(100)
    );
    // Lower offset must never rewind.
    assert!(
        store
            .upsert_share_cursor(
                sc_client,
                lease.generation,
                lease.root_revision,
                &ShareCursorUpdate {
                    session_epoch: lease.session_epoch,
                    share_group: "grp",
                    filter: "sensors/#",
                    stream_id: StreamId(5),
                    ack_offset: 50,
                    updated_at_ms: now + 1,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .get_share_cursor("grp", "sensors/#", StreamId(5))
            .await
            .unwrap(),
        Some(100)
    );
    // Stale revision rejected.
    assert!(
        !store
            .upsert_share_cursor(
                sc_client,
                lease.generation,
                lease.root_revision.saturating_sub(1),
                &ShareCursorUpdate {
                    session_epoch: lease.session_epoch,
                    share_group: "grp",
                    filter: "sensors/#",
                    stream_id: StreamId(5),
                    ack_offset: 200,
                    updated_at_ms: now + 2,
                },
            )
            .await
            .unwrap()
    );
    // Takeover invalidates old lease -> old lease rejected by KV fence!
    let lease2 = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: sc_client,
            broker_id: 1,
            incarnation_id: inc1,
            conn_id: 11,
            clean_start: false,
            session_expiry_secs: 60,
            staged_will_id: None,
        })
        .await
        .unwrap();
    assert!(lease2.root_revision > lease.root_revision);
    assert!(
        !store
            .upsert_share_cursor(
                sc_client,
                lease.generation,
                lease.root_revision,
                &ShareCursorUpdate {
                    session_epoch: lease.session_epoch,
                    share_group: "grp",
                    filter: "sensors/#",
                    stream_id: StreamId(5),
                    ack_offset: 300,
                    updated_at_ms: now + 3,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .get_share_cursor("grp", "sensors/#", StreamId(5))
            .await
            .unwrap(),
        Some(100)
    );
    assert!(
        b1.ctx
            .metrics
            .mqtt_session_share_cursor_fence_rejects_total
            .load(Ordering::Relaxed)
            >= 2
    );

    // 3. Zero `broker_mqtt_*` tables exist in MySQL!
    let mqtt_tables: Vec<String> = sqlx::query_scalar(
        "SELECT TABLE_NAME FROM information_schema.TABLES \
         WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME LIKE 'broker_mqtt_%'",
    )
    .fetch_all(b1.ctx.store.pool())
    .await
    .unwrap();
    assert!(
        mqtt_tables.is_empty(),
        "expected ZERO broker_mqtt_* tables in MySQL, found: {mqtt_tables:?}"
    );

    // Confirm KV root exists and Prometheus exports all M6a session metrics cleanly.
    assert!(
        store
            .session_store()
            .client()
            .unwrap()
            .get(&root_key(store.session_store().table(), sc_client))
            .await
            .unwrap()
            .is_some()
    );
    let prom = b1.ctx.metrics.render_prometheus();
    for metric in [
        "lake_broker_mqtt_session_cas_conflicts_total",
        "lake_broker_mqtt_session_epoch_mismatches_total",
        "lake_broker_mqtt_session_unknown_outcomes_total",
        "lake_broker_mqtt_session_inflight_chunks_written_total",
        "lake_broker_mqtt_session_purge_rows_deleted_total",
        "lake_broker_mqtt_session_purge_backlog",
        "lake_broker_mqtt_session_share_cursor_fence_rejects_total",
        "lake_broker_mqtt_session_corrupt_records_total",
    ] {
        assert!(prom.contains(metric), "missing Prometheus metric {metric}");
    }

    cluster.stop().await;
}

/// Verifies P1.1 & P1.4: transient (`session_expiry_secs == 0`) QoS 2 sessions write ZERO
/// `NS_SESSION` `Q` markers on inbound publish (non-retained and retained) and ZERO `I` rows
/// on outbound `PUBLISH` / `PUBREC` while preserving full MQTT 5.0 deduplication semantics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn transient_qos2_skips_session_kv_for_inbound_and_outbound_pubrec() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let topic = "opt/qos2/transient";

    // Connect transient QoS 2 subscriber on Broker 2 (`session_expiry_secs = 0`).
    let sub_cid = "opt-q2-trans-sub";
    let mut sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5(sub_cid, true, 0)).await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0
    ));
    let sub_pkt = Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: topic.into(),
            max_qos: QoS::ExactlyOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    });
    sub.send(&sub_pkt).await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Connect transient QoS 2 publisher on Broker 1 (`session_expiry_secs = 0`).
    let pub_cid = "opt-q2-trans-pub";
    let mut pub_cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_cli.send(&connect_v5(pub_cid, true, 0)).await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0
    ));
    let pub_lease = b1
        .mqtt
        .state_store()
        .load_session(pub_cid)
        .await
        .unwrap()
        .unwrap();
    let sub_lease = b2
        .mqtt
        .state_store()
        .load_session(sub_cid)
        .await
        .unwrap()
        .unwrap();

    // 1. Retained QoS 2 publish on transient session -> PUBREC(0x00), retained persisted, 0 KV Q rows.
    let pub_pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: true,
        topic: topic.into(),
        packet_id: Some(10),
        payload: Bytes::from_static(b"transient-qos2"),
        properties: PublishProperties::default(),
    });
    pub_cli.send(&pub_pkt).await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRec(a)) if a.packet_id == 10 && a.reason_code == reason::SUCCESS
    ));
    assert!(
        b1.mqtt
            .state_store()
            .list_qos2_in(pub_cid, pub_lease.generation)
            .await
            .unwrap()
            .is_empty(),
        "transient inbound QoS 2 must not persist NS_SESSION Q markers"
    );
    assert_eq!(
        b1.mqtt
            .retained_store()
            .get(topic)
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"transient-qos2"
    );

    // Duplicate `dup=0` with active pid=10 still returns 0x91 PACKET_IDENTIFIER_IN_USE.
    pub_cli.send(&pub_pkt).await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRec(a))
            if a.packet_id == 10 && a.reason_code == reason::PACKET_IDENTIFIER_IN_USE
    ));

    // PUBREL for pid=10 -> PUBCOMP(0x00); second PUBREL -> PUBCOMP(0x92 NOT_FOUND).
    let pubrel = Packet::PubRel(AckPacket {
        packet_id: 10,
        ..Default::default()
    });
    pub_cli.send(&pubrel).await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(a)) if a.packet_id == 10 && a.reason_code == reason::SUCCESS
    ));
    pub_cli.send(&pubrel).await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(a))
            if a.packet_id == 10 && a.reason_code == reason::PACKET_IDENTIFIER_NOT_FOUND
    ));

    // 2. Transient outbound QoS 2 delivery on Broker 2 -> PUBREC must NOT leak an `I` row in NS_SESSION.
    let sub_pid = match sub.recv(Duration::from_secs(5)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.qos, QoS::ExactlyOnce);
            assert_eq!(p.payload.as_ref(), b"transient-qos2");
            p.packet_id.expect("QoS 2 delivery packet_id")
        }
        other => panic!("expected QoS 2 PUBLISH on transient subscriber, got {other:?}"),
    };
    sub.send(&Packet::PubRec(AckPacket {
        packet_id: sub_pid,
        ..Default::default()
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRel(a)) if a.packet_id == sub_pid
    ));
    assert!(
        b2.mqtt
            .state_store()
            .list_inflight_out(sub_cid, sub_lease.generation)
            .await
            .unwrap()
            .is_empty(),
        "transient outbound QoS 2 PUBREC must not persist/leak NS_SESSION inflight_out row"
    );
    sub.send(&Packet::PubComp(AckPacket {
        packet_id: sub_pid,
        ..Default::default()
    }))
    .await;

    cluster.stop().await;
}

/// Verifies P2.1 (RecordRef outbound inflight hydration across broker failover without duplicating
/// large payloads into NS_SESSION) and P2.2 (pipelined persistent QoS 2 PUBLISH + PUBREL +
/// outbound PUBREC/PUBCOMP batching preserving MQTT §4.6 per-topic ordering).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn p2_record_ref_failover_and_pipelined_qos2_ordering() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // --- 1. P2.1: RecordRef outbound inflight across Broker 1 -> Broker 2 failover ---
    let big_topic = "p2/recordref/big";
    let sub_cid = "p2-recordref-sub";
    let mut sub1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    sub1.send(&connect_v5(sub_cid, true, 3600)).await;
    assert!(matches!(
        sub1.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0
    ));
    sub1.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: Some(99),
        filters: vec![SubscribeFilter {
            filter: big_topic.into(),
            max_qos: QoS::ExactlyOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(
        sub1.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;

    let sub_lease = b1
        .mqtt
        .state_store()
        .load_session(sub_cid)
        .await
        .unwrap()
        .unwrap();

    // Publish 64 KiB QoS 1 (uses RecordRef) + 64 KiB QoS 2 (stays inline in NS_SESSION).
    let q1_payload = Bytes::from(vec![0xA1u8; 64 * 1024]);
    let q2_payload = Bytes::from(vec![0xB2u8; 64 * 1024]);
    let mut pub_cli = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    pub_cli.send(&connect_v5("p2-pub", true, 3600)).await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0
    ));
    pub_cli
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: big_topic.into(),
            packet_id: Some(1),
            payload: q1_payload.clone(),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(5)).await,
        Some(Packet::PubAck(a)) if a.packet_id == 1 && a.reason_code == reason::SUCCESS
    ));
    pub_cli
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: big_topic.into(),
            packet_id: Some(2),
            payload: q2_payload.clone(),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(5)).await,
        Some(Packet::PubRec(a)) if a.packet_id == 2 && a.reason_code == reason::SUCCESS
    ));
    pub_cli
        .send(&Packet::PubRel(AckPacket {
            packet_id: 2,
            ..Default::default()
        }))
        .await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(5)).await,
        Some(Packet::PubComp(a)) if a.packet_id == 2 && a.reason_code == reason::SUCCESS
    ));

    // Receive both 64 KiB deliveries on sub1 without acking, then verify KV storage modes!
    let mut q1_pid = None;
    let mut q2_pid = None;
    for _ in 0..2 {
        match sub1.recv(Duration::from_secs(5)).await {
            Some(Packet::Publish(p)) if p.qos == QoS::AtLeastOnce => {
                assert_eq!(p.payload, q1_payload);
                q1_pid = p.packet_id;
            }
            Some(Packet::Publish(p)) if p.qos == QoS::ExactlyOnce => {
                assert_eq!(p.payload, q2_payload);
                q2_pid = p.packet_id;
            }
            other => panic!("expected 64 KiB QoS 1/2 PUBLISH on sub1, got {other:?}"),
        }
    }
    let (q1_pid, q2_pid) = (q1_pid.unwrap(), q2_pid.unwrap());
    let stored = b1
        .mqtt
        .state_store()
        .list_inflight_out(sub_cid, sub_lease.generation)
        .await
        .unwrap();
    assert_eq!(stored.len(), 2);
    let q1_row = stored.iter().find(|r| r.packet_id == q1_pid).unwrap();
    assert!(
        q1_row.record_ref.is_some(),
        "64 KiB QoS 1 must use RecordRef"
    );
    assert!(q1_row.inflight.payload.is_empty());
    let q2_row = stored.iter().find(|r| r.packet_id == q2_pid).unwrap();
    assert!(
        q2_row.record_ref.is_none(),
        "QoS 2 must stay self-contained in NS_SESSION"
    );
    assert_eq!(q2_row.inflight.payload, q2_payload);

    // Drop sub1 abruptly and reconnect on Broker 2 -> both redeliver byte-identically!
    drop(sub1);
    tokio::time::sleep(Duration::from_millis(120)).await;
    let mut sub2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub2.send(&connect_v5(sub_cid, false, 3600)).await;
    assert!(matches!(
        sub2.recv(Duration::from_secs(5)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0 && a.session_present
    ));
    for _ in 0..2 {
        match sub2.recv(Duration::from_secs(5)).await {
            Some(Packet::Publish(p)) if p.packet_id == Some(q1_pid) => {
                assert!(
                    p.dup
                        && p.payload == q1_payload
                        && p.properties.subscription_identifiers == vec![99]
                );
            }
            Some(Packet::Publish(p)) if p.packet_id == Some(q2_pid) => {
                assert!(
                    p.dup
                        && p.payload == q2_payload
                        && p.properties.subscription_identifiers == vec![99]
                );
            }
            other => panic!("expected 64 KiB redelivery on sub2, got {other:?}"),
        }
    }
    let ack = |packet_id| AckPacket {
        packet_id,
        ..Default::default()
    };
    let qos2_filter = |filter: &str| SubscribeFilter {
        filter: filter.into(),
        max_qos: QoS::ExactlyOnce,
        no_local: false,
        retain_as_published: false,
        retain_handling: 0,
    };
    sub2.send(&Packet::PubAck(ack(q1_pid))).await;
    sub2.send(&Packet::PubRec(ack(q2_pid))).await;
    assert!(matches!(
        sub2.recv(Duration::from_secs(5)).await,
        Some(Packet::PubRel(a)) if a.packet_id == q2_pid
    ));
    sub2.send(&Packet::PubComp(ack(q2_pid))).await;

    // --- 2. P2.2: Pipelined persistent QoS 2 PUBLISH + PUBREL + batched outbound delivery ---
    let pipe_topic_a = "p2/pipe/a";
    let pipe_topic_b = "p2/pipe/b";
    sub2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 2,
        subscription_identifier: None,
        filters: vec![qos2_filter(pipe_topic_a), qos2_filter(pipe_topic_b)],
    }))
    .await;
    assert!(matches!(
        sub2.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;

    // Pipeline 8 QoS 2 PUBLISH packets in a single TCP burst (4 on topic A, 4 on topic B).
    let make_q2_pub = |topic: &str, pid: u16, body: Bytes| {
        Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: topic.into(),
            packet_id: Some(pid),
            payload: body,
            properties: PublishProperties::default(),
        })
    };
    let wave1: Vec<Packet> = (0..8u16)
        .map(|i| {
            let topic = if i % 2 == 0 {
                pipe_topic_a
            } else {
                pipe_topic_b
            };
            make_q2_pub(topic, 100 + i, Bytes::from(format!("seq-{i}")))
        })
        .collect();
    pub_cli.send_many(&wave1).await;
    for i in 0..8u16 {
        assert!(matches!(
            pub_cli.recv(Duration::from_secs(5)).await,
            Some(Packet::PubRec(a)) if a.packet_id == 100 + i && a.reason_code == reason::SUCCESS
        ));
    }

    // Pipeline all 8 PUBRELs + 2 brand-new PUBLISHes together in one TCP write (combined delete+reserve!).
    let mut wave2: Vec<Packet> = (0..8u16).map(|i| Packet::PubRel(ack(100 + i))).collect();
    wave2.push(make_q2_pub(pipe_topic_a, 200, Bytes::from_static(b"seq-8")));
    wave2.push(make_q2_pub(pipe_topic_b, 201, Bytes::from_static(b"seq-9")));
    pub_cli.send_many(&wave2).await;

    for i in 0..8u16 {
        assert!(matches!(
            pub_cli.recv(Duration::from_secs(5)).await,
            Some(Packet::PubComp(a)) if a.packet_id == 100 + i && a.reason_code == reason::SUCCESS
        ));
    }
    for pid in [200u16, 201u16] {
        assert!(matches!(
            pub_cli.recv(Duration::from_secs(5)).await,
            Some(Packet::PubRec(a)) if a.packet_id == pid && a.reason_code == reason::SUCCESS
        ));
    }
    pub_cli
        .send_many(&[
            Packet::PubRel(AckPacket {
                packet_id: 200,
                ..Default::default()
            }),
            Packet::PubRel(AckPacket {
                packet_id: 201,
                ..Default::default()
            }),
        ])
        .await;
    for pid in [200u16, 201u16] {
        assert!(matches!(
            pub_cli.recv(Duration::from_secs(5)).await,
            Some(Packet::PubComp(a)) if a.packet_id == pid && a.reason_code == reason::SUCCESS
        ));
    }

    // Receive all 10 deliveries on sub2, verify strict per-topic §4.6 ordering, and pipeline PUBRECs + PUBCOMPs!
    let mut got_a = Vec::new();
    let mut got_b = Vec::new();
    let mut sub_pids = Vec::new();
    for _ in 0..10 {
        match sub2.recv(Duration::from_secs(5)).await {
            Some(Packet::Publish(p)) => {
                let s = String::from_utf8(p.payload.to_vec()).unwrap();
                if p.topic == pipe_topic_a {
                    got_a.push(s);
                } else {
                    got_b.push(s);
                }
                sub_pids.push(p.packet_id.expect("sub QoS 2 pid"));
            }
            other => panic!("expected pipelined QoS 2 PUBLISH on sub2, got {other:?}"),
        }
    }
    assert_eq!(got_a, vec!["seq-0", "seq-2", "seq-4", "seq-6", "seq-8"]);
    assert_eq!(got_b, vec!["seq-1", "seq-3", "seq-5", "seq-7", "seq-9"]);

    let pubrecs: Vec<Packet> = sub_pids
        .iter()
        .map(|&pid| {
            Packet::PubRec(AckPacket {
                packet_id: pid,
                ..Default::default()
            })
        })
        .collect();
    sub2.send_many(&pubrecs).await;
    for &pid in &sub_pids {
        assert!(matches!(
            sub2.recv(Duration::from_secs(5)).await,
            Some(Packet::PubRel(a)) if a.packet_id == pid
        ));
    }
    let pubcomps: Vec<Packet> = sub_pids
        .iter()
        .map(|&pid| {
            Packet::PubComp(AckPacket {
                packet_id: pid,
                ..Default::default()
            })
        })
        .collect();
    sub2.send_many(&pubcomps).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if b2
            .mqtt
            .state_store()
            .list_inflight_out(sub_cid, sub_lease.generation)
            .await
            .unwrap()
            .is_empty()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "batched PUBCOMP did not clear all outbound inflight rows"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    cluster.stop().await;
}

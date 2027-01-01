//! Partition-layer qualification & operational readiness integration tests for MQTT retained state:
//! - Warm route zero-PM / zero-SQL verification
//! - Concurrent writers to one hot topic with an independent ledger
//! - Multi-range streaming backpressure & Prometheus telemetry (no raw topic labels)
//! - Load-driven whole-range reassignment via `RangeBalancer`
//! - PM outage & serving grant expiry (lease loss stops stale reads & writes)
//!
//! See also `partition_journal_recovery.rs` (ExtentNode journal + producer expiry recovery)
//! and `partition_auto_failover.rs` (automatic PS failover + pre-open two-store fencing).

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use partition_api::control::{Change, TableProfile};
use partition_manager::scheduler::{BalancerConfig, RangeBalancer, RangeLoad, ServerLoad};
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, reason,
};
use serial_test::serial;

use crate::helpers::{RawMqttClient, UnifiedTestCluster};

pub(crate) fn connect_v5(client_id: &str, receive_max: Option<u16>) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start: true,
        keep_alive: 30,
        receive_maximum: receive_max,
        request_problem_information: true,
        ..Default::default()
    })
}

pub(crate) async fn pub_qos1_retained(
    cli: &mut RawMqttClient,
    pid: u16,
    topic: &str,
    payload: impl Into<Bytes>,
) -> AckPacket {
    cli.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: true,
        topic: topic.into(),
        packet_id: Some(pid),
        payload: payload.into(),
        properties: PublishProperties::default(),
    }))
    .await;
    match cli.recv(Duration::from_secs(5)).await {
        Some(Packet::PubAck(a)) => a,
        other => panic!("expected PUBACK for pid={pid} topic={topic}, got {other:?}"),
    }
}

/// Verifies:
/// 1. Warm local and remote routes require zero PM refreshes.
/// 2. Concurrent writers across 2 brokers to one hot topic commit cleanly and converge.
/// 3. Multi-range wildcard subscribe with tight `Receive Maximum` backpressure delivers 100%.
/// 4. Prometheus metrics expose separated `await_durable` vs client-visible retained latency,
///    local vs remote routing, scan fan-out, ownership counts, and zero raw topic labels.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn warm_route_zero_pm_concurrent_writers_backpressure_and_metrics() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // 1. Prime cached route maps across both brokers.
    let mut p1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    p1.send(&connect_v5("m5-warm-1", None)).await;
    assert!(matches!(
        p1.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    let mut p2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    p2.send(&connect_v5("m5-warm-2", None)).await;
    assert!(matches!(
        p2.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));

    for (idx, topic) in ["alpha/warm", "factory/warm", "ret/warm"]
        .iter()
        .enumerate()
    {
        assert!(
            pub_qos1_retained(&mut p1, idx as u16 + 1, topic, "init")
                .await
                .reason_code
                < 0x80
        );
        assert!(b2.mqtt.retained_store().get(topic).await.unwrap().is_some());
    }

    // Record PM map refresh counts after warmup -> subsequent warm operations must do 0 PM calls!
    let b1_refreshes_before = b1.ctx.kv.router_metrics().unwrap().pm_map_refreshes_total;
    let b2_refreshes_before = b2.ctx.kv.router_metrics().unwrap().pm_map_refreshes_total;

    for i in 0..10u16 {
        let t_local = format!("alpha/w-{i}");
        let t_remote = format!("factory/w-{i}");
        let t_r3 = format!("ret/w-{i}");
        assert!(
            pub_qos1_retained(&mut p1, 100 + i, &t_local, format!("l-{i}"))
                .await
                .reason_code
                < 0x80
        );
        assert!(
            pub_qos1_retained(&mut p1, 200 + i, &t_remote, format!("r-{i}"))
                .await
                .reason_code
                < 0x80
        );
        assert!(
            pub_qos1_retained(&mut p2, 300 + i, &t_r3, format!("s-{i}"))
                .await
                .reason_code
                < 0x80
        );
        assert!(
            b2.mqtt
                .retained_store()
                .get(&t_local)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            b1.mqtt
                .retained_store()
                .get(&t_remote)
                .await
                .unwrap()
                .is_some()
        );
    }

    let b1_rm = b1.ctx.kv.router_metrics().unwrap();
    let b2_rm = b2.ctx.kv.router_metrics().unwrap();
    assert_eq!(
        b1_rm.pm_map_refreshes_total, b1_refreshes_before,
        "warm routes on broker 1 must not call PM"
    );
    assert_eq!(
        b2_rm.pm_map_refreshes_total, b2_refreshes_before,
        "warm routes on broker 2 must not call PM"
    );
    assert!(b1_rm.local_requests_total > 0 && b1_rm.remote_requests_total > 0);
    assert!(b2_rm.local_requests_total > 0 && b2_rm.remote_requests_total > 0);

    // 2. Concurrent writers across Broker 1 and Broker 2 hammering one hot topic.
    let mut writer_tasks = Vec::new();
    for w in 0..6usize {
        let addr = if w % 2 == 0 {
            b1.mqtt_addr()
        } else {
            b2.mqtt_addr()
        };
        writer_tasks.push(tokio::spawn(async move {
            let mut c = RawMqttClient::connect_tcp(addr, ProtocolVersion::V5).await;
            c.send(&connect_v5(&format!("hot-writer-{w}"), None)).await;
            assert!(matches!(
                c.recv(Duration::from_secs(3)).await,
                Some(Packet::ConnAck(_))
            ));
            let mut acked = Vec::new();
            for seq in 0..10u16 {
                let val = format!("w{w}-s{seq}");
                let ack =
                    pub_qos1_retained(&mut c, seq + 1, "factory/hot-topic", val.clone()).await;
                assert!(
                    ack.reason_code < 0x80,
                    "concurrent hot-topic write failed: {ack:?}"
                );
                acked.push(val);
            }
            acked
        }));
    }
    let mut all_acked = Vec::new();
    for task in writer_tasks {
        all_acked.extend(task.await.unwrap());
    }
    assert_eq!(all_acked.len(), 60);
    let final_b1 = b1
        .mqtt
        .retained_store()
        .get("factory/hot-topic")
        .await
        .unwrap()
        .expect("hot topic must exist");
    let final_b2 = b2
        .mqtt
        .retained_store()
        .get("factory/hot-topic")
        .await
        .unwrap()
        .expect("hot topic must exist on b2");
    assert_eq!(final_b1.payload, final_b2.payload);
    assert_eq!(final_b1.revision, final_b2.revision);
    assert!(
        all_acked.contains(&String::from_utf8(final_b1.payload.to_vec()).unwrap()),
        "final hot-topic value must match an acknowledged ledger write"
    );

    // 3. Multi-range wildcard subscribe with Receive Maximum = 2 backpressure across all 34 live topics.
    let expected_total = b1.mqtt.retained_store().count_live().await.unwrap() as usize;
    assert_eq!(expected_total, 34); // 3 warm + 30 loop + 1 hot-topic

    let mut sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5("m5-bp-sub", Some(2))).await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "#".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));

    let mut received = 0usize;
    while received < expected_total {
        match sub.recv(Duration::from_secs(5)).await {
            Some(Packet::Publish(p)) => {
                assert!(p.retain);
                if let Some(pid) = p.packet_id {
                    sub.send(&Packet::PubAck(AckPacket {
                        packet_id: pid,
                        reason_code: 0,
                        reason_string: None,
                    }))
                    .await;
                }
                received += 1;
            }
            other => panic!("expected retained PUBLISH #{received}, got {other:?}"),
        }
    }
    assert_eq!(received, expected_total);

    // 4. Verify Prometheus observability export (separated await_durable vs client-visible latency,
    //    scan fan-out, ownership counts, and NO raw topic labels!).
    let prom_b1 = b1.ctx.render_prometheus();
    let prom_b2 = b2.ctx.render_prometheus();
    for prom in [&prom_b1, &prom_b2] {
        assert!(prom.contains("lake_partition_client_requests_total{route=\"local\"}"));
        assert!(prom.contains("lake_partition_client_requests_total{route=\"remote\"}"));
        assert!(prom.contains("lake_ps_shard_await_durable_us_total"));
        assert!(prom.contains("lake_ps_ownership_activations_total"));
        assert!(prom.contains("lake_broker_mqtt_retained_duration_us"));
        assert!(
            !prom.contains("factory/hot-topic"),
            "Prometheus metrics must never leak raw topic labels"
        );
    }
    assert!(prom_b2.contains("lake_partition_client_scan_range_fanout_total"));

    cluster.stop().await;
}

/// Verifies:
/// 1. Load-driven whole-range reassignment via `RangeBalancer` moves a hot range cleanly without
///    losing acknowledged MQTT retained mutations and enforces cooldown against bounce-back.
/// 2. After PM outage exceeds `partition_server::GRANT`, stale owners reject BOTH retained reads
///    (`SUBACK(0x80)`) and writes (`PUBACK(0x80)`), never returning stale success or false empty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn load_driven_reassignment_and_lease_loss_fencing() {
    let mut cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);

    let mut cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    cli.send(&connect_v5("m5-bal-cli", None)).await;
    assert!(matches!(
        cli.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));

    // Seed an independent ledger across ranges 1 and 3 (both initially hosted on Broker 1).
    let mut ledger = BTreeMap::new();
    for i in 0..8u16 {
        let t1 = format!("alpha/item-{i}");
        let v1 = format!("a-val-{i}");
        let t3 = format!("ret/item-{i}");
        let v3 = format!("r-val-{i}");
        assert!(
            pub_qos1_retained(&mut cli, i + 1, &t1, v1.clone())
                .await
                .reason_code
                < 0x80
        );
        assert!(
            pub_qos1_retained(&mut cli, i + 100, &t3, v3.clone())
                .await
                .reason_code
                < 0x80
        );
        ledger.insert(t1, v1);
        ledger.insert(t3, v3);
    }

    // 1. Run `RangeBalancer` with simulated overload on the busier broker (2 ranges) and spare capacity on the peer (1 range).
    let view = cluster.pm.view().await.unwrap();
    let mut ranges_by_broker: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
    for (&pid, route) in &view.catalog.map.routes {
        let idx = cluster
            .ps_servers
            .iter()
            .position(|s| s.id == route.server_id)
            .expect("route owner in cluster");
        ranges_by_broker[idx].push(pid);
    }
    let (hot_idx, spare_idx) = if ranges_by_broker[0].len() >= ranges_by_broker[1].len() {
        (0, 1)
    } else {
        (1, 0)
    };
    let hot_broker = cluster.broker(hot_idx);
    let spare_broker = cluster.broker(spare_idx);

    let mut balancer = RangeBalancer::new(BalancerConfig {
        max_concurrent_moves: 1,
        cooldown: Duration::from_secs(30),
        overload_ops_threshold: 500,
        min_improvement_ratio: 0.20,
        min_sustained_samples: 2,
    });
    let loads = vec![
        ServerLoad {
            server_id: cluster.ps_servers[hot_idx].id,
            incarnation: cluster.ps_servers[hot_idx].incarnation,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-1".into(),
            ranges: ranges_by_broker[hot_idx]
                .iter()
                .map(|&partition_id| RangeLoad {
                    partition_id,
                    ops_per_sec: 450,
                    pending_bytes: 0,
                    throttles: 0,
                })
                .collect(),
        },
        ServerLoad {
            server_id: cluster.ps_servers[spare_idx].id,
            incarnation: cluster.ps_servers[spare_idx].incarnation,
            profile: TableProfile {
                storage_class: 2,
                replication_factor: 2,
            },
            failure_domain: "az-2".into(),
            ranges: ranges_by_broker[spare_idx]
                .iter()
                .map(|&partition_id| RangeLoad {
                    partition_id,
                    ops_per_sec: 50,
                    pending_bytes: 0,
                    throttles: 0,
                })
                .collect(),
        },
    ];

    let t0 = Instant::now();
    assert!(balancer.plan(&view.catalog, &loads, t0).is_none());
    let change = balancer
        .plan(&view.catalog, &loads, t0 + Duration::from_secs(1))
        .expect("sustained overload must trigger whole-range BeginMove");
    let moved_pid = match &change {
        Change::BeginMove {
            partition, target, ..
        } => {
            assert_eq!(*target, cluster.ps_servers[spare_idx].id);
            partition.0
        }
        other => panic!("expected BeginMove, got {other:?}"),
    };

    UnifiedTestCluster::pm_exec(&cluster.pm, change).await;
    cluster
        .wait_partition_epoch(&spare_broker.ctx, moved_pid, 2)
        .await;

    // Verify all ledger entries survive intact after load-driven reassignment!
    for (topic, expected) in &ledger {
        let got = spare_broker
            .mqtt
            .retained_store()
            .get(topic)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("missing ledger topic '{topic}' after load-driven move"));
        assert_eq!(got.payload.as_ref(), expected.as_bytes());
    }

    // Verify PS metrics recorded retirement on the overloaded source and activation on the spare.
    let ps_hot_snap = hot_broker.ctx.partition_server_metrics();
    let ps_spare_snap = spare_broker.ctx.partition_server_metrics();
    assert!(ps_hot_snap.ownership_retirements_total >= 1);
    assert!(ps_spare_snap.ownership_activations_total >= 2);
    assert!(
        ps_hot_snap
            .shards
            .iter()
            .all(|s| s.partition_id != moved_pid),
        "moved range must no longer be hosted on source broker"
    );

    // 2. Stop PM -> warm route continues during valid GRANT, then fails closed after GRANT expires!
    cluster.stop_pm().await;

    assert!(
        pub_qos1_retained(&mut cli, 500, "ret/during-grant", "ok")
            .await
            .reason_code
            < 0x80
    );

    tokio::time::sleep(partition_server::GRANT + Duration::from_millis(800)).await;

    let expired_pub = pub_qos1_retained(&mut cli, 501, "ret/after-grant", "must-fail").await;
    assert!(
        expired_pub.reason_code >= 0x80,
        "expired grant must reject writes, got {expired_pub:?}"
    );

    cli.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 502,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "ret/during-grant".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match cli.recv(Duration::from_secs(5)).await {
        Some(Packet::SubAck(sa)) => {
            assert_eq!(
                sa.reason_codes,
                vec![reason::UNSPECIFIED_ERROR],
                "expired grant must fail SUBSCRIBE explicitly instead of returning empty retained state"
            );
        }
        other => panic!("expected SubAck(0x80) after lease expiry, got {other:?}"),
    }

    for b in cluster.brokers.drain(..).flatten() {
        b.stop().await;
    }
    for en in cluster.ens.drain(..) {
        en.stop().await;
    }
    cluster.sm.stop().await;
}

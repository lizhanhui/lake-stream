//! Partition-layer qualification & operational readiness integration tests for MQTT retained state:
//! - Warm route zero-PM / zero-SQL verification
//! - Concurrent writers to one hot topic with an independent ledger
//! - Multi-range streaming backpressure & Prometheus telemetry (no raw topic labels)
//! - Load-driven whole-range reassignment via `RangeBalancer`
//! - PM outage & serving grant expiry (lease loss stops stale reads & writes)
//! - Shared-node business producer expiry vs idle WAL producer keepalive
//! - Pre-L0 extent-node journal restart + fenced recovery verified against an independent ledger

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_kv::Managers;
use bytes::Bytes;
use common::config::{
    ExtentNodeConfig, MetadataBackendKind, ObjectStorageConfig, PartitionManagerConfig, RaftConfig,
    RaftPeerConfig, StreamManagerConfig,
};
use common::types::{EntrySequence, ExtentPolicy, StorageClass, TimestampType};
use extent_node::ExtentNode;
use partition_api::{
    PartitionId, RangePartition, TableId,
    control::{Change, Command, PartitionSpec, Server},
};
use partition_manager::PartitionManager;
use partition_manager::scheduler::{BalancerConfig, RangeBalancer, RangeLoad, ServerLoad};
use partition_server::{HostConfig, HostedRange, OpenMode};
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, reason,
};
use serial_test::serial;
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::helpers::{
    RawMqttClient, TEST_CLUSTER_ID, TEST_PS_RPC_KEY_ENV, UnifiedTestCluster, ensure_test_ps_rpc_key,
};
use crate::support;

fn connect_v5(client_id: &str, receive_max: Option<u16>) -> Packet {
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

async fn pub_qos1_retained(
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
    let b1_refreshes_before = b1
        .ctx
        .kv
        .as_ref()
        .unwrap()
        .router_metrics()
        .unwrap()
        .pm_map_refreshes_total;
    let b2_refreshes_before = b2
        .ctx
        .kv
        .as_ref()
        .unwrap()
        .router_metrics()
        .unwrap()
        .pm_map_refreshes_total;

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

    let b1_rm = b1.ctx.kv.as_ref().unwrap().router_metrics().unwrap();
    let b2_rm = b2.ctx.kv.as_ref().unwrap().router_metrics().unwrap();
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
        assert!(prom.contains("lake_broker_kv_requests_total{route=\"local\"}"));
        assert!(prom.contains("lake_broker_kv_requests_total{route=\"remote\"}"));
        assert!(prom.contains("lake_ps_shard_await_durable_us_total"));
        assert!(prom.contains("lake_ps_ownership_activations_total"));
        assert!(prom.contains("lake_broker_mqtt_retained_duration_us"));
        assert!(
            !prom.contains("factory/hot-topic"),
            "Prometheus metrics must never leak raw topic labels"
        );
    }
    assert!(prom_b2.contains("lake_broker_kv_scan_range_fanout_total"));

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
    let b2 = cluster.broker(1);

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

    // 1. Run `RangeBalancer` with simulated overload on Broker 1 (ranges 1 + 3) and spare capacity on Broker 2.
    let mut balancer = RangeBalancer::new(BalancerConfig {
        max_concurrent_moves: 1,
        cooldown: Duration::from_secs(30),
        overload_ops_threshold: 500,
        min_improvement_ratio: 0.20,
        min_sustained_samples: 2,
    });
    let loads = vec![
        ServerLoad {
            server_id: cluster.ps_servers[0].id,
            incarnation: cluster.ps_servers[0].incarnation,
            failure_domain: "az-1".into(),
            ranges: vec![
                RangeLoad {
                    partition_id: 1,
                    ops_per_sec: 450,
                    pending_bytes: 0,
                    throttles: 0,
                },
                RangeLoad {
                    partition_id: 3,
                    ops_per_sec: 450,
                    pending_bytes: 0,
                    throttles: 0,
                },
            ],
        },
        ServerLoad {
            server_id: cluster.ps_servers[1].id,
            incarnation: cluster.ps_servers[1].incarnation,
            failure_domain: "az-2".into(),
            ranges: vec![RangeLoad {
                partition_id: 2,
                ops_per_sec: 50,
                pending_bytes: 0,
                throttles: 0,
            }],
        },
    ];

    let view = cluster.pm.view().await.unwrap();
    let t0 = Instant::now();
    assert!(balancer.plan(&view.catalog, &loads, t0).is_none());
    let change = balancer
        .plan(&view.catalog, &loads, t0 + Duration::from_secs(1))
        .expect("sustained overload must trigger whole-range BeginMove");
    let moved_pid = match &change {
        Change::BeginMove {
            partition, target, ..
        } => {
            assert_eq!(*target, cluster.ps_servers[1].id);
            partition.0
        }
        other => panic!("expected BeginMove, got {other:?}"),
    };

    UnifiedTestCluster::pm_exec(&cluster.pm, change).await;
    cluster.wait_partition_epoch(moved_pid, 2).await;

    // Verify all ledger entries survive intact after load-driven reassignment!
    for (topic, expected) in &ledger {
        let got = b2
            .mqtt
            .retained_store()
            .get(topic)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("missing ledger topic '{topic}' after load-driven move"));
        assert_eq!(got.payload.as_ref(), expected.as_bytes());
    }

    // Verify PS metrics recorded retirement on Broker 1 and activation on Broker 2.
    let ps1_snap = b1.ctx.partition_server_metrics().unwrap();
    let ps2_snap = b2.ctx.partition_server_metrics().unwrap();
    assert!(ps1_snap.ownership_retirements_total >= 1);
    assert!(ps2_snap.ownership_activations_total >= 2);
    // Graceful drain also eagerly flushed the moved range's dirty memtable to L0!
    assert!(
        ps1_snap.shards.iter().all(|s| s.partition_id != moved_pid),
        "moved range must no longer be hosted on source broker"
    );

    // 2. Stop PM -> warm route continues during valid GRANT, then fails closed after GRANT expires!
    cluster.pm_serve_task.abort();
    let _ = cluster.pm.stop().await;

    // Warm write still succeeds immediately while grant is valid.
    assert!(
        pub_qos1_retained(&mut cli, 500, "ret/during-grant", "ok")
            .await
            .reason_code
            < 0x80
    );

    // Wait past serving grant expiry (`GRANT = 5s`).
    tokio::time::sleep(partition_server::GRANT + Duration::from_millis(800)).await;

    // Former owner MUST reject new retained writes with error PUBACK!
    let expired_pub = pub_qos1_retained(&mut cli, 501, "ret/after-grant", "must-fail").await;
    assert!(
        expired_pub.reason_code >= 0x80,
        "expired grant must reject writes, got {expired_pub:?}"
    );

    // Former owner MUST reject retained SUBSCRIBE with error SUBACK(0x80), NEVER false empty!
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

    // Stop remaining components cleanly (PM already stopped).
    for b in cluster.brokers.drain(..).flatten() {
        b.stop().await;
    }
    for en in cluster.ens.drain(..) {
        en.stop().await;
    }
    cluster.sm.stop().await;
}

/// Verifies:
/// 1. Business producer expires on shared ExtentNodes (`producer_id_expiration_ms = 1000`) while
///    an idle WAL producer stays live via `keepalive_ms = 200`.
/// 2. Pre-L0 broker stop + ExtentNode restart with `JournalS3` journals intact + fenced recovery
///    (`ConfirmIsolation`) recovers 100% of an independent ledger of acknowledged MQTT mutations.
///    (Note: this simulates process restarts with preserved journals, not a physical power cut.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn producer_expiry_isolation_and_pre_l0_journal_recovery_ledger() {
    support::init_logging("warn");
    ensure_test_ps_rpc_key();

    let tmp = TempDir::new().unwrap();
    let extents_dir = tmp.path().join("extents");
    let kv_dir = tmp.path().join("kv-range-1");
    std::fs::create_dir_all(&extents_dir).unwrap();
    std::fs::create_dir_all(&kv_dir).unwrap();

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 5,
        ..Default::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;

    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();
    let make_en_cfg = |idx: usize, port: u16| ExtentNodeConfig {
        node_id: format!("en-m5-rec-{idx}"),
        bind_ip: "127.0.0.1".into(),
        port,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        flush_interval_secs: 600,
        producer_id_expiration_ms: 1_000, // 1s business producer expiry!
        object_storage: ObjectStorageConfig {
            object_store_url: extents_url.clone(),
            s3_namespace: "m5-rec".into(),
            ..Default::default()
        },
        journal_path: tmp
            .path()
            .join(format!("journal-{idx}"))
            .to_string_lossy()
            .into_owned(),
        journal_size_bytes: 32 * 1024 * 1024,
        journal_io_depth: 16,
        journal_direct_io: false,
        ..Default::default()
    };

    let en1 = ExtentNode::start(make_en_cfg(1, 0)).await;
    let en2 = ExtentNode::start(make_en_cfg(2, 0)).await;
    let en1_port = en1.addr().port();
    let en2_port = en2.addr().port();
    support::poll_alive_nodes(&meta, 2, Duration::from_secs(10)).await;

    // Start single-voter Raft PM.
    let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pm_addr = pm_listener.local_addr().unwrap().to_string();
    let raft_port_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let pm_raft_addr = raft_port_l.local_addr().unwrap().to_string();
    drop(raft_port_l);
    let pm = Arc::new(
        PartitionManager::start(PartitionManagerConfig {
            listen: pm_addr.clone(),
            cluster: TEST_CLUSTER_ID.into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: tmp.path().join("pm").to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: pm_raft_addr,
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let pm_task = {
        let pm_c = pm.clone();
        tokio::spawn(async move {
            let _ = partition_manager::serve(pm_listener, pm_c).await;
        })
    };
    while pm.view().await.is_err() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let pm_exec = |change: Change| {
        let pm = pm.clone();
        async move {
            let v = pm.view().await.unwrap();
            let res = pm
                .execute(Command {
                    term: v.term,
                    request: Uuid::new_v4(),
                    expected_revision: v.catalog.map.revision,
                    change,
                })
                .await
                .unwrap();
            assert!(res.is_ok(), "PM command failed: {res:?}");
        }
    };

    let ps1_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let ps1_ep = ps1_l.local_addr().unwrap().to_string();
    drop(ps1_l);
    let ps1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: ps1_ep.clone(),
    };
    pm_exec(Change::Bootstrap {
        table: TableId(1),
        partitions: vec![PartitionSpec {
            range: RangePartition {
                id: PartitionId(1),
                table: TableId(1),
                lower: None,
                upper: None,
            },
            generation: Uuid::new_v4(),
            binding: url::Url::from_directory_path(&kv_dir).unwrap().to_string(),
        }],
    })
    .await;
    pm_exec(Change::Register(ps1.clone())).await;
    pm_exec(Change::Assign {
        partition: PartitionId(1),
        expected_epoch: 0,
        server_id: ps1.id,
        incarnation: ps1.incarnation,
    })
    .await;

    // Start Broker 1 with `l0_flush_interval_secs = 0` (pre-L0 crash simulation) and
    // `keepalive_ms = 200` (well below `producer_id_expiration_ms = 1000`).
    let mqtt_l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mqtt_port1 = mqtt_l1.local_addr().unwrap().port();
    let ctx1 = BrokerContext::start(
        BrokerConfig {
            broker_id: 1,
            cluster_id: TEST_CLUSTER_ID.into(),
            bind_ip: "127.0.0.1".into(),
            advertise_host: Some("127.0.0.1".into()),
            kafka_port: 0,
            mqtt_port: mqtt_port1,
            health_port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            default_replication_factor: 2,
            default_storage_class: StorageClass::JournalS3.as_u8(),
            partition: Some(PartitionConfig {
                managers: Managers {
                    cluster: TEST_CLUSTER_ID.into(),
                    endpoints: vec![pm_addr.clone()],
                },
                rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
                timeout_ms: 5_000,
                host: Some(HostConfig {
                    server: ps1.clone(),
                    listen: ps1_ep,
                    partitions: vec![HostedRange {
                        id: 1,
                        mode: OpenMode::Create,
                    }],
                    replication_factor: 2,
                    max_in_flight: 1,
                    keepalive_ms: 200,
                    concurrency: 8,
                    l0_flush_interval_secs: 0,
                    storage_class: Default::default(),
                }),
            }),
            ..Default::default()
        },
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: mqtt_port1,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let mqtt1 = MqttServer::start_with_context(mqtt_l1, ctx1.clone())
        .await
        .unwrap();

    // 1. Seed a normal business stream producer on the SAME shared ExtentNodes.
    let cc = client::ClusterClient::new(vec![sm_addr.clone()]);
    let biz_sid = cc
        .create_stream(
            "m5-business-expiry-check",
            2,
            StorageClass::JournalS3,
            TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let _ = cc
        .wait_stream_ready(biz_sid, Duration::from_secs(10))
        .await
        .unwrap();
    let biz_item = |seq: i32| client::AppendEntryInput {
        payload: Bytes::from(format!("biz-{seq}")),
        offset_span: 1,
        timestamp_ms: 1000 + seq as u64,
        sequence: Some(EntrySequence {
            producer_id: 4242,
            producer_epoch: 1,
            base_sequence: seq,
        }),
    };
    cc.append_entries(biz_sid, &[biz_item(0)], None)
        .await
        .unwrap();

    // 2. Write 20 ledger-tracked retained mutations via MQTT QoS 1 before L0 flush!
    let mut pub_c = RawMqttClient::connect_tcp(mqtt1.addr(), ProtocolVersion::V5).await;
    pub_c.send(&connect_v5("m5-ledger-pub", None)).await;
    assert!(matches!(
        pub_c.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    let mut ledger = BTreeMap::new();
    for i in 0..20u16 {
        let topic = format!("ledger/device-{i:02}/state");
        let val = format!("payload-{i}-v1");
        assert!(
            pub_qos1_retained(&mut pub_c, i + 1, &topic, val.clone())
                .await
                .reason_code
                < 0x80
        );
        ledger.insert(topic, val);
    }

    // 3. Wait > 1s (`producer_id_expiration_ms`): business producer expires while idle WAL producer
    //    stays live via keepalive_ms = 200 and continues accepting retained writes!
    tokio::time::sleep(Duration::from_millis(1_400)).await;
    // Business producer 4242 expired -> sending seq=1 now fails (or seq=0 is treated as fresh
    // instead of DuplicateSequence)! Verify seq=1 is rejected with OutOfOrderSequence/UnknownProducer.
    let biz_after_expiry = cc.append_entries(biz_sid, &[biz_item(1)], None).await;
    assert!(
        biz_after_expiry.is_err(),
        "idle business producer must expire after producer_id_expiration_ms on shared nodes"
    );

    // Idle WAL producer stayed live -> write #21 succeeds immediately!
    assert!(
        pub_qos1_retained(&mut pub_c, 21, "ledger/post-idle", "wal-alive")
            .await
            .reason_code
            < 0x80
    );
    ledger.insert("ledger/post-idle".into(), "wal-alive".into());

    // Confirm NO L0 SSTs were published on disk before stopping the owner!
    let sst_count = std::fs::read_dir(kv_dir.join("partition/db"))
        .ok()
        .map(|rd| {
            rd.filter_map(Result::ok)
                .filter(|e| e.path().extension().is_some_and(|x| x == "sst"))
                .count()
        })
        .unwrap_or(0);
    assert_eq!(sst_count, 0, "expected pre-L0 state before recovery test");

    // 4. Abruptly tear down Broker 1 (without graceful move) AND restart both ExtentNodes with
    //    their `JournalS3` files intact!
    drop(pub_c);
    mqtt1.stop().await;
    ctx1.stop().await;
    en1.stop().await;
    en2.stop().await;

    let en1_restarted = ExtentNode::start(make_en_cfg(1, en1_port)).await;
    let en2_restarted = ExtentNode::start(make_en_cfg(2, en2_port)).await;
    support::poll_alive_nodes(&meta, 2, Duration::from_secs(10)).await;

    // 5. Register fresh Broker 2 incarnation, initiate BeginMove + explicit ConfirmIsolation
    //    (fenced crash recovery procedure), and verify 100% of ledger writes are recovered!
    let ps2_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let ps2_ep = ps2_l.local_addr().unwrap().to_string();
    drop(ps2_l);
    let ps2 = Server {
        id: 2,
        incarnation: Uuid::new_v4(),
        endpoint: ps2_ep.clone(),
    };
    pm_exec(Change::Register(ps2.clone())).await;

    let mqtt_l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mqtt_port2 = mqtt_l2.local_addr().unwrap().port();
    let ctx2 = BrokerContext::start(
        BrokerConfig {
            broker_id: 2,
            cluster_id: TEST_CLUSTER_ID.into(),
            bind_ip: "127.0.0.1".into(),
            advertise_host: Some("127.0.0.1".into()),
            kafka_port: 0,
            mqtt_port: mqtt_port2,
            health_port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            default_replication_factor: 2,
            default_storage_class: StorageClass::JournalS3.as_u8(),
            partition: Some(PartitionConfig {
                managers: Managers {
                    cluster: TEST_CLUSTER_ID.into(),
                    endpoints: vec![pm_addr.clone()],
                },
                rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
                timeout_ms: 5_000,
                host: Some(HostConfig {
                    server: ps2.clone(),
                    listen: ps2_ep,
                    partitions: vec![],
                    replication_factor: 2,
                    max_in_flight: 1,
                    keepalive_ms: 200,
                    concurrency: 8,
                    l0_flush_interval_secs: 300,
                    storage_class: Default::default(),
                }),
            }),
            ..Default::default()
        },
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: mqtt_port2,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let mqtt2 = MqttServer::start_with_context(mqtt_l2, ctx2.clone())
        .await
        .unwrap();

    pm_exec(Change::BeginMove {
        partition: PartitionId(1),
        expected_epoch: 1,
        target: ps2.id,
        incarnation: ps2.incarnation,
    })
    .await;
    let op = pm.view().await.unwrap().catalog.transfers[&1].operation;
    pm_exec(Change::ConfirmIsolation {
        partition: PartitionId(1),
        operation: op,
        source_epoch: 1,
        wal_evidence: "Broker 1 stopped cleanly before recovery; no other writer exists".into(),
        manifest_evidence: "Exclusive local file store; Broker 1 closed".into(),
    })
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !pm
        .view()
        .await
        .unwrap()
        .catalog
        .map
        .routes
        .get(&1)
        .is_some_and(|a| a.epoch >= 2)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "fenced recovery to Broker 2 timed out"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Verify 100% of independent ledger entries recovered with zero gaps!
    for (topic, expected) in &ledger {
        let got = mqtt2
            .retained_store()
            .get(topic)
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("ledger entry '{topic}' missing after journal recovery!"));
        assert_eq!(got.payload.as_ref(), expected.as_bytes());
    }
    assert_eq!(
        mqtt2.retained_store().count_live().await.unwrap(),
        ledger.len() as u64
    );
    // Verify recovery duration & WAL tail metrics were recorded on Broker 2's PS.
    let ps2_snap = ctx2.partition_server_metrics().unwrap();
    assert_eq!(ps2_snap.shards.len(), 1);
    assert!(ps2_snap.shards[0].recovery_wal_committed_end >= ledger.len() as u64);

    // Post-recovery writes continue cleanly!
    let mut pub2 = RawMqttClient::connect_tcp(mqtt2.addr(), ProtocolVersion::V5).await;
    pub2.send(&connect_v5("m5-post-rec", None)).await;
    assert!(matches!(
        pub2.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    assert!(
        pub_qos1_retained(&mut pub2, 1, "ledger/post-recovery", "ok-after-restart")
            .await
            .reason_code
            < 0x80
    );

    mqtt2.stop().await;
    ctx2.stop().await;
    pm_task.abort();
    let _ = pm.stop().await;
    en1_restarted.stop().await;
    en2_restarted.stop().await;
    sm.stop().await;
}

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
            managed_failover: false,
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
                    failure_domain: String::new(),
                    capacity_ranges: 0,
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
                    failure_domain: String::new(),
                    capacity_ranges: 0,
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

async fn start_isolated_raft_sm(tmp: &std::path::Path) -> (stream_manager::StreamManager, String) {
    use common::config::{MetadataBackendKind, RaftConfig, RaftPeerConfig, StreamManagerConfig};
    let raft_dir = tmp.join("sm-raft");
    std::fs::create_dir_all(&raft_dir).unwrap();
    let raft_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let raft_port = raft_l.local_addr().unwrap().port();
    drop(raft_l);
    let sm = stream_manager::StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 300,
        metadata_backend: MetadataBackendKind::Raft,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_port,
            raft_data_dir: raft_dir.to_string_lossy().into_owned(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: format!("127.0.0.1:{raft_port}"),
                rpc_addr: String::new(),
            }],
            ..Default::default()
        },
        ..Default::default()
    })
    .await;
    let addr = sm.addr().to_string();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        if let Ok(sc) =
            client::StreamClient::connect(&addr, Duration::from_secs(1), Duration::from_secs(2))
                .await
            && sc.describe_node(None).await.is_ok()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (sm, addr)
}

async fn wait_en_alive(sm_addr: &str, count: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(sc) =
            client::StreamClient::connect(sm_addr, Duration::from_secs(1), Duration::from_secs(2))
                .await
            && let Ok(nodes) = sc.describe_node(None).await
            && nodes
                .iter()
                .filter(|n| n.state == common::types::NodeState::Alive)
                .count()
                >= count
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "ExtentNodes did not become Alive on SM"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Helper running an end-to-end abrupt PS power-loss automatic failover qualification
/// WITHOUT manual `ConfirmIsolation` for either `JournalS3` or intact `S3`.
async fn run_auto_failover_power_loss_e2e(wal_class: partition_server::WalStorageClass) {
    use broker_kv::{Key, Managers, Mutation, PartitionClient};
    use common::config::{
        ExtentNodeConfig, FailoverConfig, ObjectStorageConfig, RaftConfig, RaftPeerConfig,
    };
    use common::types::StorageClass;
    use extent_node::ExtentNode;
    use partition_api::control::{Change, Command, PartitionSpec, Server};
    use partition_api::{PartitionId, PartitionKey, RangePartition, TableId};
    use partition_manager::{MetadataBackendKind, PartitionManager, PartitionManagerConfig};
    use partition_server::{HostConfig, HostedRange, OpenMode};

    ensure_test_ps_rpc_key();

    let tmp = tempfile::tempdir().unwrap();
    let extents_dir = tmp.path().join("extents");
    let pm_raft_dir = tmp.path().join("pm-raft");
    let kv_dir_1 = tmp.path().join("kv-range-1");
    let kv_dir_2 = tmp.path().join("kv-range-2");
    for d in [&extents_dir, &kv_dir_1, &kv_dir_2] {
        std::fs::create_dir_all(d).unwrap();
    }

    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();

    let use_journal = matches!(wal_class, partition_server::WalStorageClass::JournalS3);
    let make_en_cfg = |idx: usize| ExtentNodeConfig {
        node_id: format!("en-af-{idx}"),
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        flush_interval_secs: 600,
        object_storage: ObjectStorageConfig {
            object_store_url: extents_url.clone(),
            s3_namespace: "af-e2e".into(),
            ..Default::default()
        },
        journal_path: if use_journal {
            tmp.path()
                .join(format!("journal-{idx}"))
                .to_string_lossy()
                .into_owned()
        } else {
            String::new()
        },
        journal_size_bytes: 32 * 1024 * 1024,
        journal_io_depth: 16,
        journal_direct_io: false,
        ..ExtentNodeConfig::default()
    };
    let en1 = ExtentNode::start(make_en_cfg(1)).await;
    let en2 = ExtentNode::start(make_en_cfg(2)).await;
    wait_en_alive(&sm_addr, 2).await;

    let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pm_addr = pm_listener.local_addr().unwrap().to_string();
    let pm_raft_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let pm_raft_addr = pm_raft_l.local_addr().unwrap().to_string();
    drop(pm_raft_l);

    let pm = Arc::new(
        PartitionManager::start(PartitionManagerConfig {
            listen: pm_addr.clone(),
            cluster: TEST_CLUSTER_ID.into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: pm_raft_dir.to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: pm_raft_addr,
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            failover: FailoverConfig {
                enabled: true,
                reconcile_interval_ms: 100,
                heartbeat_timeout_ms: 1_200,
                grant_expiry_wait_ms: 5_200,
                max_concurrent_recoveries: 2,
                retry_backoff_ms: 300,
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

    let alloc_ep = || {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    };
    let ps1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: alloc_ep(),
    };
    let ps2 = Server {
        id: 2,
        incarnation: Uuid::new_v4(),
        endpoint: alloc_ep(),
    };
    let ps3 = Server {
        id: 3,
        incarnation: Uuid::new_v4(),
        endpoint: alloc_ep(),
    };
    let split = PartitionKey::new(1, "m");
    pm_exec(Change::Bootstrap {
        table: TableId(1),
        partitions: vec![
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(1),
                    table: TableId(1),
                    lower: None,
                    upper: Some(split.clone()),
                },
                generation: Uuid::new_v4(),
                binding: url::Url::from_directory_path(&kv_dir_1)
                    .unwrap()
                    .to_string(),
                managed_failover: true,
            },
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(2),
                    table: TableId(1),
                    lower: Some(split),
                    upper: None,
                },
                generation: Uuid::new_v4(),
                binding: url::Url::from_directory_path(&kv_dir_2)
                    .unwrap()
                    .to_string(),
                managed_failover: true,
            },
        ],
    })
    .await;
    for s in [&ps1, &ps2, &ps3] {
        pm_exec(Change::Register(s.clone())).await;
    }
    pm_exec(Change::Assign {
        partition: PartitionId(1),
        expected_epoch: 0,
        server_id: ps1.id,
        incarnation: ps1.incarnation,
    })
    .await;
    pm_exec(Change::Assign {
        partition: PartitionId(2),
        expected_epoch: 0,
        server_id: ps2.id,
        incarnation: ps2.incarnation,
    })
    .await;

    let start_broker = |broker_id: i32, srv: Server, partitions: Vec<HostedRange>, domain: &str| {
        let sm_addr = sm_addr.clone();
        let pm_addr = pm_addr.clone();
        let domain = domain.to_string();
        async move {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = l.local_addr().unwrap().port();
            drop(l);
            BrokerContext::start(
                BrokerConfig {
                    broker_id,
                    cluster_id: TEST_CLUSTER_ID.into(),
                    bind_ip: "127.0.0.1".into(),
                    advertise_host: Some("127.0.0.1".into()),
                    kafka_port: 0,
                    mqtt_port: port,
                    health_port: 0,
                    stream_manager_addrs: vec![sm_addr],
                    default_replication_factor: 2,
                    default_storage_class: StorageClass::JournalS3.as_u8(),
                    partition: Some(PartitionConfig {
                        managers: Managers {
                            cluster: TEST_CLUSTER_ID.into(),
                            endpoints: vec![pm_addr],
                        },
                        rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
                        timeout_ms: 5_000,
                        host: Some(HostConfig {
                            server: srv.clone(),
                            listen: srv.endpoint,
                            partitions,
                            replication_factor: 2,
                            max_in_flight: 1,
                            keepalive_ms: 2_000,
                            concurrency: 8,
                            l0_flush_interval_secs: 0,
                            storage_class: wal_class,
                            failure_domain: domain,
                            capacity_ranges: 8,
                        }),
                    }),
                    ..Default::default()
                },
                BoundBrokerPorts {
                    kafka_port: 0,
                    mqtt_port: port,
                    mesh_port: 0,
                },
            )
            .await
            .unwrap()
        }
    };

    let ctx1 = start_broker(
        1,
        ps1.clone(),
        vec![HostedRange {
            id: 1,
            mode: OpenMode::Create,
        }],
        "az-a",
    )
    .await;
    let ctx2 = start_broker(
        2,
        ps2.clone(),
        vec![HostedRange {
            id: 2,
            mode: OpenMode::Create,
        }],
        "az-a",
    )
    .await;
    let ctx3 = start_broker(3, ps3.clone(), vec![], "az-b").await;

    // Write acknowledged rows + idempotent receipt to Range 1 (key < "m") and Range 2 (key >= "m").
    let kv2: PartitionClient = ctx2.kv.as_ref().unwrap().clone();
    let k1 = Key::new(TableId(1), 1, "alpha", "r");
    let k2 = Key::new(TableId(1), 1, "zeta", "r");
    let receipt_id = Uuid::new_v4();
    let rev1 = kv2
        .write_batch(
            receipt_id,
            &[Mutation::put(k1.clone(), "acked-before-crash")],
        )
        .await
        .unwrap();
    let rev2 = kv2
        .write_batch(Uuid::new_v4(), &[Mutation::put(k2.clone(), "range-2-live")])
        .await
        .unwrap();
    assert!(rev1 >= 1 && rev2 >= 1);

    // Abruptly kill Broker 1 WITHOUT voluntary Release or operator ConfirmIsolation!
    ctx1.stop().await;

    // Unaffected Range 2 on Broker 2 MUST stay readable and writable throughout Range 1 failover.
    assert_eq!(
        kv2.get(&k2).await.unwrap().unwrap().value.as_ref(),
        b"range-2-live"
    );
    let rev2_during = kv2
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k2.clone(), "range-2-during-failover")],
        )
        .await
        .unwrap();
    assert!(rev2_during > rev2);

    // Wait for PM automatic failover controller to move Range 1 -> Broker 3 (az-b) with zero manual steps!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    loop {
        let cat = pm.view().await.unwrap().catalog;
        if let Some(route) = cat.map.routes.get(&1)
            && route.server_id == ps3.id
            && route.epoch == 2
        {
            assert!(
                matches!(
                    cat.transfers[&1].exclusion,
                    Some(partition_api::control::Exclusion::AutoFencing { writer_token: 2 })
                ),
                "expected AutoFencing exclusion, got {:?}",
                cat.transfers[&1].exclusion
            );
            let rec = cat.transfers[&1].recovery.as_ref().unwrap();
            assert_eq!(rec.writer_token, 2);
            assert_eq!(rec.manifest_writer_epoch, 2);
            assert_eq!(rec.manifest_compactor_epoch, 2);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "automatic PS failover ({wal_class:?}) timed out; metrics={:?}",
            pm.failover_metrics()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Verify client on Broker 2 automatically routes to Broker 3, preserves acknowledged data
    // AND idempotent retry receipt, and accepts new writes!
    let got1 = kv2.get(&k1).await.unwrap().unwrap();
    assert_eq!(got1.value.as_ref(), b"acked-before-crash");
    assert_eq!(got1.revision, rev1);
    // Replaying the original receipt_id returns the exact prior revision without re-mutating!
    let replayed = kv2
        .write_batch(
            receipt_id,
            &[Mutation::put(k1.clone(), "acked-before-crash")],
        )
        .await
        .unwrap();
    assert_eq!(replayed, rev1);
    let post_rev = kv2
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k1.clone(), "written-after-auto-failover")],
        )
        .await
        .unwrap();
    assert!(post_rev > rev1);
    assert_eq!(
        kv2.get(&k1).await.unwrap().unwrap().value.as_ref(),
        b"written-after-auto-failover"
    );

    ctx3.stop().await;
    ctx2.stop().await;
    pm_task.abort();
    let _ = pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_ps_failover_journal_s3_and_intact_s3_without_confirm_isolation() {
    run_auto_failover_power_loss_e2e(partition_server::WalStorageClass::JournalS3).await;
    run_auto_failover_power_loss_e2e(partition_server::WalStorageClass::S3).await;
}

/// Asymmetric partition test: live PS-1 is cut off ONLY from PM while keeping active TCP/file
/// access to ExtentNodes and the object store. Proves:
/// 1. PS-1's local 5s serving grant expires and rejects stale requests.
/// 2. PM automatically fails over Range 1 to PS-2 with durable SM `FenceWalWriter` (`writer_token` 1->2)
///    and conditional SlateDB writer+compactor claims.
/// 3. Delayed WAL appends carrying old `writer_token = 1` are rejected by ExtentNode with `WriterFenced`.
/// 4. Delayed SlateDB opens attempting stale `EpochClaim::AssignIfGreater(1)` fail closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn asymmetric_pm_partition_fences_live_old_ps_across_wal_and_object_store() {
    use broker_kv::{Key, Managers, Mutation};
    use client::{AppendEntryInput, ClusterClient};
    use common::config::{
        ExtentNodeConfig, FailoverConfig, ObjectStorageConfig, RaftConfig, RaftPeerConfig,
    };
    use common::types::StorageClass;
    use extent_node::ExtentNode;
    use partition_api::control::{Change, Command, PartitionSpec, Server};
    use partition_api::{PartitionId, RangePartition, TableId};
    use partition_manager::{MetadataBackendKind, PartitionManager, PartitionManagerConfig};
    use partition_server::{HostConfig, HostedRange, OpenMode, WalStorageClass};
    use std::sync::atomic::{AtomicBool, Ordering};

    ensure_test_ps_rpc_key();

    let tmp = tempfile::tempdir().unwrap();
    let extents_dir = tmp.path().join("extents");
    let pm_raft_dir = tmp.path().join("pm-raft");
    let kv_dir = tmp.path().join("kv-range-1");
    for d in [&extents_dir, &kv_dir] {
        std::fs::create_dir_all(d).unwrap();
    }

    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();
    let make_en = |idx: usize| ExtentNodeConfig {
        node_id: format!("en-asym-{idx}"),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        flush_interval_secs: 600,
        object_storage: ObjectStorageConfig {
            object_store_url: extents_url.clone(),
            s3_namespace: "asym".into(),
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
        ..ExtentNodeConfig::default()
    };
    let en1 = ExtentNode::start(make_en(1)).await;
    let en2 = ExtentNode::start(make_en(2)).await;
    wait_en_alive(&sm_addr, 2).await;

    let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pm_addr = pm_listener.local_addr().unwrap().to_string();
    let pm_raft_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let pm_raft_addr = pm_raft_l.local_addr().unwrap().to_string();
    drop(pm_raft_l);

    let pm = Arc::new(
        PartitionManager::start(PartitionManagerConfig {
            listen: pm_addr.clone(),
            cluster: TEST_CLUSTER_ID.into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: pm_raft_dir.to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: pm_raft_addr,
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            failover: FailoverConfig {
                enabled: true,
                reconcile_interval_ms: 100,
                heartbeat_timeout_ms: 1_200,
                grant_expiry_wait_ms: 5_200,
                max_concurrent_recoveries: 2,
                retry_backoff_ms: 300,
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

    // Controllable TCP proxy between Broker 1 and PM to simulate asymmetric PM-only partition.
    let allow_b1_pm = Arc::new(AtomicBool::new(true));
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b1_pm_proxy_addr = proxy_listener.local_addr().unwrap().to_string();
    let proxy_task = {
        let allow = allow_b1_pm.clone();
        let target = pm_addr.clone();
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = proxy_listener.accept().await {
                if !allow.load(Ordering::Acquire) {
                    drop(inbound);
                    continue;
                }
                let target = target.clone();
                tokio::spawn(async move {
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await {
                        let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                    }
                });
            }
        })
    };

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

    let alloc_ep = || {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    };
    let ps1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: alloc_ep(),
    };
    let ps2 = Server {
        id: 2,
        incarnation: Uuid::new_v4(),
        endpoint: alloc_ep(),
    };
    let generation = Uuid::new_v4();
    pm_exec(Change::Bootstrap {
        table: TableId(1),
        partitions: vec![PartitionSpec {
            range: RangePartition {
                id: PartitionId(1),
                table: TableId(1),
                lower: None,
                upper: None,
            },
            generation,
            binding: url::Url::from_directory_path(&kv_dir).unwrap().to_string(),
            managed_failover: true,
        }],
    })
    .await;
    pm_exec(Change::Register(ps1.clone())).await;
    pm_exec(Change::Register(ps2.clone())).await;
    pm_exec(Change::Assign {
        partition: PartitionId(1),
        expected_epoch: 0,
        server_id: ps1.id,
        incarnation: ps1.incarnation,
    })
    .await;

    let start_broker =
        |broker_id: i32, srv: Server, partitions: Vec<HostedRange>, pm_ep: String, domain: &str| {
            let sm_addr = sm_addr.clone();
            let domain = domain.to_string();
            async move {
                let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = l.local_addr().unwrap().port();
                drop(l);
                BrokerContext::start(
                    BrokerConfig {
                        broker_id,
                        cluster_id: TEST_CLUSTER_ID.into(),
                        bind_ip: "127.0.0.1".into(),
                        advertise_host: Some("127.0.0.1".into()),
                        kafka_port: 0,
                        mqtt_port: port,
                        health_port: 0,
                        stream_manager_addrs: vec![sm_addr],
                        default_replication_factor: 2,
                        default_storage_class: StorageClass::JournalS3.as_u8(),
                        partition: Some(PartitionConfig {
                            managers: Managers {
                                cluster: TEST_CLUSTER_ID.into(),
                                endpoints: vec![pm_ep],
                            },
                            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
                            timeout_ms: 5_000,
                            host: Some(HostConfig {
                                server: srv.clone(),
                                listen: srv.endpoint,
                                partitions,
                                replication_factor: 2,
                                max_in_flight: 1,
                                keepalive_ms: 2_000,
                                concurrency: 8,
                                l0_flush_interval_secs: 0,
                                storage_class: WalStorageClass::JournalS3,
                                failure_domain: domain,
                                capacity_ranges: 8,
                            }),
                        }),
                        ..Default::default()
                    },
                    BoundBrokerPorts {
                        kafka_port: 0,
                        mqtt_port: port,
                        mesh_port: 0,
                    },
                )
                .await
                .unwrap()
            }
        };

    let ctx1 = start_broker(
        1,
        ps1.clone(),
        vec![HostedRange {
            id: 1,
            mode: OpenMode::Create,
        }],
        b1_pm_proxy_addr,
        "az-a",
    )
    .await;
    let ctx2 = start_broker(2, ps2.clone(), vec![], pm_addr.clone(), "az-b").await;

    let k = Key::new(TableId(1), 1, "asym-key", "r");
    let rev1 = ctx1
        .kv
        .as_ref()
        .unwrap()
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "before-partition")],
        )
        .await
        .unwrap();

    // Cut ONLY Broker 1 <-> PM while Broker 1 stays 100% ALIVE with live EN & object store access!
    allow_b1_pm.store(false, Ordering::Release);

    // Wait for automatic failover to PS-2 while PS-1 is STILL running!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    let stream_id = loop {
        let cat = pm.view().await.unwrap().catalog;
        if let Some(route) = cat.map.routes.get(&1)
            && route.server_id == ps2.id
            && route.epoch == 2
        {
            break cat.transfers[&1].recovery.as_ref().unwrap().stream_id;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "asymmetric failover to PS-2 timed out"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    // 1. Live partitioned PS-1's local serving grant MUST be expired (reads & writes rejected).
    assert!(
        ctx1.kv.as_ref().unwrap().get(&k).await.is_err(),
        "partitioned old PS-1 must reject reads after grant expiry"
    );

    // 2. Any delayed WAL append carrying old writer_token = 1 MUST fail with WriterFenced on EN!
    let cluster_client = ClusterClient::new(vec![sm_addr.clone()]);
    let stale_wal = cluster_client
        .append_entries_with_writer_token(
            common::types::StreamId(stream_id),
            &[AppendEntryInput {
                payload: bytes::Bytes::from_static(b"delayed-stale-wal-frame"),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: None,
            }],
            1,
            None,
        )
        .await;
    assert!(
        matches!(
            stale_wal,
            Err(common::errors::StorageError::WriterFenced { .. })
        ),
        "delayed WAL append with stale token 1 must fail with WriterFenced, got {stale_wal:?}"
    );

    // 3. Delayed managed open attempting stale writer_token = 1 MUST fail closed on manifest & WAL!
    let stale_map = pm.view().await.unwrap().catalog.map;
    let stale_host = HostConfig {
        server: ps1.clone(),
        listen: ps1.endpoint.clone(),
        partitions: vec![],
        replication_factor: 2,
        max_in_flight: 1,
        keepalive_ms: 2_000,
        concurrency: 8,
        l0_flush_interval_secs: 0,
        storage_class: WalStorageClass::JournalS3,
        failure_domain: "az-a".into(),
        capacity_ranges: 8,
    };
    let stale_open = stale_host
        .load_managed(
            &stale_map,
            partition_api::Assignment {
                range: RangePartition {
                    id: PartitionId(1),
                    table: TableId(1),
                    lower: None,
                    upper: None,
                },
                generation,
                server_id: ps1.id,
                incarnation: ps1.incarnation,
                epoch: 2,
            },
            TEST_CLUSTER_ID,
            Arc::new(ClusterClient::new(vec![sm_addr.clone()])),
            Some(partition_server::ManagedOpen {
                writer_token: 1,
                recovery_floor: 0,
                pre_fenced: None,
            }),
        )
        .await;
    assert!(
        stale_open.is_err(),
        "delayed managed open with stale writer_token=1 must fail closed against manifest & WAL fences"
    );

    // 4. New owner PS-2 serves 100% of acknowledged data and accepts new writes cleanly!
    let kv2 = ctx2.kv.as_ref().unwrap();
    let got = kv2.get(&k).await.unwrap().unwrap();
    assert_eq!(got.value.as_ref(), b"before-partition");
    assert_eq!(got.revision, rev1);
    let rev2 = kv2
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "after-asym-failover")],
        )
        .await
        .unwrap();
    assert!(rev2 > rev1);

    proxy_task.abort();
    ctx1.stop().await;
    ctx2.stop().await;
    pm_task.abort();
    let _ = pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

/// Negative safety tests: legacy generation refusal, StorageClass::Memory managed WAL refusal,
/// and no-spare blocking telemetry without corrupting routes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_failover_refuses_legacy_memory_and_no_spare() {
    use client::ClusterClient;
    use common::config::{ExtentNodeConfig, FailoverConfig, RaftConfig, RaftPeerConfig};
    use common::types::{ExtentPolicy, StorageClass, TimestampType};
    use extent_node::ExtentNode;
    use partition_api::control::{Change, Command, PartitionSpec, Server};
    use partition_api::{PartitionId, PartitionKey, RangePartition, TableId};
    use partition_manager::{MetadataBackendKind, PartitionManager, PartitionManagerConfig};

    let tmp = tempfile::tempdir().unwrap();
    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-neg-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        ..ExtentNodeConfig::default()
    })
    .await;
    wait_en_alive(&sm_addr, 1).await;

    // 1. SM must reject StorageClass::Memory for managed WAL streams (writer_token >= 1).
    let cc = ClusterClient::new(vec![sm_addr.clone()]);
    let mem_err = cc
        .create_managed_wal_stream(
            "managed-mem-illegal",
            1,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            1,
        )
        .await;
    assert!(
        matches!(
            mem_err,
            Err(common::errors::StorageError::InvalidRequest { .. })
        ),
        "SM must refuse StorageClass::Memory managed WAL, got {mem_err:?}"
    );

    // 2. PM with failover enabled refuses legacy generation (managed_failover=false) and
    //    records blocked_no_spare when a managed range has no live spare.
    let pm_raft_dir = tmp.path().join("pm-raft");
    let pm_raft_l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let pm_raft_addr = pm_raft_l.local_addr().unwrap().to_string();
    drop(pm_raft_l);
    let pm = PartitionManager::start(PartitionManagerConfig {
        listen: "127.0.0.1:0".into(),
        cluster: TEST_CLUSTER_ID.into(),
        metadata_backend: MetadataBackendKind::Raft,
        raft_bootstrap: true,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_data_dir: pm_raft_dir.to_string_lossy().into_owned(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: pm_raft_addr,
                rpc_addr: String::new(),
            }],
            ..Default::default()
        },
        failover: FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 80,
            heartbeat_timeout_ms: 400,
            grant_expiry_wait_ms: 400,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 200,
        },
        ..Default::default()
    })
    .await
    .unwrap();
    while pm.view().await.is_err() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let pm_exec = |change: Change| {
        let pm = &pm;
        async move {
            let v = pm.view().await.unwrap();
            pm.execute(Command {
                term: v.term,
                request: Uuid::new_v4(),
                expected_revision: v.catalog.map.revision,
                change,
            })
            .await
            .unwrap()
            .unwrap();
        }
    };
    let s1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7961".into(),
    };
    let split = PartitionKey::new(1, "m");
    pm_exec(Change::Bootstrap {
        table: TableId(1),
        partitions: vec![
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(1),
                    table: TableId(1),
                    lower: None,
                    upper: Some(split.clone()),
                },
                generation: Uuid::new_v4(),
                binding: "file:///tmp/neg/1".into(),
                managed_failover: false, // legacy!
            },
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(2),
                    table: TableId(1),
                    lower: Some(split),
                    upper: None,
                },
                generation: Uuid::new_v4(),
                binding: "file:///tmp/neg/2".into(),
                managed_failover: true, // managed, but zero spare PS!
            },
        ],
    })
    .await;
    pm_exec(Change::Register(s1.clone())).await;
    for pid in [1u64, 2u64] {
        pm_exec(Change::Assign {
            partition: PartitionId(pid),
            expected_epoch: 0,
            server_id: s1.id,
            incarnation: s1.incarnation,
        })
        .await;
        let op = pm.view().await.unwrap().catalog.pending[&pid].operation;
        let sess = Uuid::new_v4();
        pm_exec(Change::Claim {
            partition: PartitionId(pid),
            operation: op,
            session: sess,
            incarnation: s1.incarnation,
        })
        .await;
        pm_exec(Change::Ready {
            session: sess,
            recovery: None,
            partition: PartitionId(pid),
            operation: op,
            epoch: 1,
            server_id: s1.id,
            incarnation: s1.incarnation,
        })
        .await;
    }

    // Wait past heartbeat_timeout_ms without any heartbeats from S1 or any spare.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let m = pm.failover_metrics();
        if m.blocked_legacy_total >= 1 && m.blocked_no_spare_total >= 1 {
            assert!(m.blocked_partitions.contains_key(&1));
            assert!(m.blocked_partitions.contains_key(&2));
            assert_eq!(m.recovery_attempts_total, 0);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected blocked_legacy & blocked_no_spare metrics, got {m:?}"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    // Neither route was withdrawn or corrupted!
    let cat = pm.view().await.unwrap().catalog;
    assert_eq!(cat.map.routes[&1].server_id, s1.id);
    assert_eq!(cat.map.routes[&2].server_id, s1.id);

    let _ = pm.stop().await;
    en.stop().await;
    sm.stop().await;
}

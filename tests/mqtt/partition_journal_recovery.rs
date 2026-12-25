//! Partition-layer ExtentNode journal & producer-expiry recovery qualification tests:
//! - Shared-node business producer expiry vs idle WAL producer keepalive
//! - Pre-L0 ExtentNode journal restart + fenced recovery verified against an independent ledger

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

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
use partition_server::{HostConfig, HostedRange, OpenMode};
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{Packet, ProtocolVersion};
use serial_test::serial;
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::helpers::{RawMqttClient, TEST_CLUSTER_ID, TEST_PS_RPC_KEY_ENV, ensure_test_ps_rpc_key};
use crate::partition_qualification::{connect_v5, pub_qos1_retained};
use crate::support;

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
                    raft_addr: "127.0.0.1:0".into(),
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

    let ps1_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps1_ep = ps1_l.local_addr().unwrap().to_string();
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
    let ctx1 = BrokerContext::start_with_options(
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
                    receipt_ttl_ms: 0,
                }),
            }),
            ..Default::default()
        },
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: mqtt_port1,
            mesh_port: 0,
        },
        broker_core::BrokerStartOptions {
            security: None,
            ps_listener: Some(ps1_l),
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
    let ps2_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps2_ep = ps2_l.local_addr().unwrap().to_string();
    let ps2 = Server {
        id: 2,
        incarnation: Uuid::new_v4(),
        endpoint: ps2_ep.clone(),
    };
    pm_exec(Change::Register(ps2.clone())).await;

    let mqtt_l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mqtt_port2 = mqtt_l2.local_addr().unwrap().port();
    let ctx2 = BrokerContext::start_with_options(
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
                    receipt_ttl_ms: 0,
                }),
            }),
            ..Default::default()
        },
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: mqtt_port2,
            mesh_port: 0,
        },
        broker_core::BrokerStartOptions {
            security: None,
            ps_listener: Some(ps2_l),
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

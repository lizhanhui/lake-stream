//! Automatic Partition Server failover with pre-open two-store fencing E2E tests:
//! - Abrupt PS power loss on both `JournalS3` and intact `S3` without manual `ConfirmIsolation`
//! - Asymmetric PM-only partition fencing a live old PS across WAL (`WriterFenced`) and object store
//! - Negative safety refusals: legacy generations, `StorageClass::Memory`, and no-spare blocking

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_kv::{Key, Managers, Mutation, PartitionClient};
use client::{AppendEntryInput, ClusterClient};
use common::config::{
    ExtentNodeConfig, FailoverConfig, MetadataBackendKind, ObjectStorageConfig,
    PartitionManagerConfig, RaftConfig, RaftPeerConfig, StreamManagerConfig,
};
use common::types::{ExtentPolicy, StorageClass, TimestampType};
use extent_node::ExtentNode;
use partition_api::control::{Change, Command, Exclusion, PartitionSpec, Server};
use partition_api::{Assignment, PartitionId, PartitionKey, RangePartition, TableId};
use partition_manager::PartitionManager;
use partition_server::{HostConfig, HostedRange, ManagedOpen, OpenMode, WalStorageClass};
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::net::TcpListener;
use uuid::Uuid;

use crate::helpers::{TEST_CLUSTER_ID, TEST_PS_RPC_KEY_ENV, ensure_test_ps_rpc_key};

async fn bind_ps_server(id: u64) -> (Server, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    (
        Server {
            id,
            incarnation: Uuid::new_v4(),
            endpoint,
        },
        listener,
    )
}

async fn start_isolated_raft_sm(tmp: &Path) -> (StreamManager, String) {
    let raft_dir = tmp.join("sm-raft");
    std::fs::create_dir_all(&raft_dir).unwrap();
    let sm = StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 300,
        metadata_backend: MetadataBackendKind::Raft,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_port: 0,
            raft_data_dir: raft_dir.to_string_lossy().into_owned(),
            raft_peers: vec![],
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

async fn start_en_pair(
    tmp: &Path,
    sm_addr: &str,
    prefix: &str,
    use_journal: bool,
) -> (ExtentNode, ExtentNode) {
    let extents_dir = tmp.join("extents");
    std::fs::create_dir_all(&extents_dir).unwrap();
    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();
    let make_cfg = |idx: usize| ExtentNodeConfig {
        node_id: format!("en-{prefix}-{idx}"),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms: 500,
        flush_interval_secs: 600,
        object_storage: ObjectStorageConfig {
            object_store_url: extents_url.clone(),
            s3_namespace: prefix.into(),
            ..Default::default()
        },
        journal_path: if use_journal {
            tmp.join(format!("journal-{idx}"))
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
    let en1 = ExtentNode::start(make_cfg(1)).await;
    let en2 = ExtentNode::start(make_cfg(2)).await;
    wait_en_alive(sm_addr, 2).await;
    (en1, en2)
}

async fn start_failover_pm(
    tmp: &Path,
    failover: FailoverConfig,
) -> (Arc<PartitionManager>, String, tokio::task::JoinHandle<()>) {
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
                raft_data_dir: tmp.join("pm-raft").to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: "127.0.0.1:0".into(),
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            failover,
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
    (pm, pm_addr, pm_task)
}

async fn pm_exec(pm: &PartitionManager, change: Change) {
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

struct PsBrokerConfig<'a> {
    broker_id: i32,
    srv: Server,
    ps_listener: TcpListener,
    partitions: Vec<HostedRange>,
    sm_addr: &'a str,
    pm_addr: &'a str,
    wal_class: WalStorageClass,
    domain: &'a str,
}

async fn start_ps_broker(cfg: PsBrokerConfig<'_>) -> Arc<BrokerContext> {
    let PsBrokerConfig {
        broker_id,
        srv,
        ps_listener,
        partitions,
        sm_addr,
        pm_addr,
        wal_class,
        domain,
    } = cfg;
    BrokerContext::start_with_options(
        BrokerConfig {
            broker_id,
            cluster_id: TEST_CLUSTER_ID.into(),
            bind_ip: "127.0.0.1".into(),
            advertise_host: Some("127.0.0.1".into()),
            kafka_port: 0,
            mqtt_port: 0,
            health_port: 0,
            stream_manager_addrs: vec![sm_addr.to_string()],
            default_replication_factor: 2,
            default_storage_class: StorageClass::JournalS3.as_u8(),
            partition: Some(PartitionConfig {
                managers: Managers {
                    cluster: TEST_CLUSTER_ID.into(),
                    endpoints: vec![pm_addr.to_string()],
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
                    failure_domain: domain.to_string(),
                    capacity_ranges: 8,
                    receipt_ttl_ms: 0,
                }),
            }),
            ..Default::default()
        },
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: 0,
            mesh_port: 0,
        },
        broker_core::BrokerStartOptions {
            security: None,
            ps_listener: Some(ps_listener),
        },
    )
    .await
    .unwrap()
}

/// End-to-end abrupt PS power-loss automatic failover qualification WITHOUT manual
/// `ConfirmIsolation` for either `JournalS3` or intact `S3`.
async fn run_auto_failover_power_loss_e2e(wal_class: WalStorageClass) {
    ensure_test_ps_rpc_key();

    let tmp = tempfile::tempdir().unwrap();
    let kv_dir_1 = tmp.path().join("kv-range-1");
    let kv_dir_2 = tmp.path().join("kv-range-2");
    std::fs::create_dir_all(&kv_dir_1).unwrap();
    std::fs::create_dir_all(&kv_dir_2).unwrap();

    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let use_journal = matches!(wal_class, WalStorageClass::JournalS3);
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "af-e2e", use_journal).await;
    let (pm, pm_addr, pm_task) = start_failover_pm(
        tmp.path(),
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 1_200,
            grant_expiry_wait_ms: 5_200,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 300,
        },
    )
    .await;

    let (ps1, ps1_l) = bind_ps_server(1).await;
    let (ps2, ps2_l) = bind_ps_server(2).await;
    let (ps3, ps3_l) = bind_ps_server(3).await;
    let split = PartitionKey::new(1, "m");
    pm_exec(
        &pm,
        Change::Bootstrap {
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
        },
    )
    .await;
    for s in [&ps1, &ps2, &ps3] {
        pm_exec(&pm, Change::Register(s.clone())).await;
    }
    pm_exec(
        &pm,
        Change::Assign {
            partition: PartitionId(1),
            expected_epoch: 0,
            server_id: ps1.id,
            incarnation: ps1.incarnation,
        },
    )
    .await;
    pm_exec(
        &pm,
        Change::Assign {
            partition: PartitionId(2),
            expected_epoch: 0,
            server_id: ps2.id,
            incarnation: ps2.incarnation,
        },
    )
    .await;

    let ctx1 = start_ps_broker(PsBrokerConfig {
        broker_id: 1,
        srv: ps1.clone(),
        ps_listener: ps1_l,
        partitions: vec![HostedRange {
            id: 1,
            mode: OpenMode::Create,
        }],
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        wal_class,
        domain: "az-a",
    })
    .await;
    let ctx2 = start_ps_broker(PsBrokerConfig {
        broker_id: 2,
        srv: ps2.clone(),
        ps_listener: ps2_l,
        partitions: vec![HostedRange {
            id: 2,
            mode: OpenMode::Create,
        }],
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        wal_class,
        domain: "az-a",
    })
    .await;
    let ctx3 = start_ps_broker(PsBrokerConfig {
        broker_id: 3,
        srv: ps3.clone(),
        ps_listener: ps3_l,
        partitions: vec![],
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        wal_class,
        domain: "az-b",
    })
    .await;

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

    // Wait for PM automatic failover controller to move Range 1 -> Broker 3 (az-b) automatically!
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
                    Some(Exclusion::AutoFencing { writer_token: 2 })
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
#[serial]
async fn automatic_ps_failover_journal_s3_and_intact_s3_without_confirm_isolation() {
    run_auto_failover_power_loss_e2e(WalStorageClass::JournalS3).await;
    run_auto_failover_power_loss_e2e(WalStorageClass::S3).await;
}

/// Asymmetric partition test: live PS-1 is cut off ONLY from PM while keeping active TCP/file
/// access to ExtentNodes and the object store. Proves:
/// 1. PS-1's local 5s serving grant expires and rejects stale requests.
/// 2. PM automatically fails over Range 1 to PS-2 with durable SM `FenceWalWriter` (`writer_token` 1->2)
///    and conditional SlateDB writer+compactor claims.
/// 3. Delayed WAL appends carrying old `writer_token = 1` are rejected by ExtentNode with `WriterFenced`.
/// 4. Delayed managed opens attempting stale `writer_token = 1` fail closed against manifest & WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn asymmetric_pm_partition_fences_live_old_ps_across_wal_and_object_store() {
    ensure_test_ps_rpc_key();

    let tmp = tempfile::tempdir().unwrap();
    let kv_dir = tmp.path().join("kv-range-1");
    std::fs::create_dir_all(&kv_dir).unwrap();

    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "asym", true).await;
    let (pm, pm_addr, pm_task) = start_failover_pm(
        tmp.path(),
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 1_200,
            grant_expiry_wait_ms: 5_200,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 300,
        },
    )
    .await;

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

    let (ps1, ps1_l) = bind_ps_server(1).await;
    let (ps2, ps2_l) = bind_ps_server(2).await;
    let generation = Uuid::new_v4();
    pm_exec(
        &pm,
        Change::Bootstrap {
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
        },
    )
    .await;
    pm_exec(&pm, Change::Register(ps1.clone())).await;
    pm_exec(&pm, Change::Register(ps2.clone())).await;
    pm_exec(
        &pm,
        Change::Assign {
            partition: PartitionId(1),
            expected_epoch: 0,
            server_id: ps1.id,
            incarnation: ps1.incarnation,
        },
    )
    .await;

    let ctx1 = start_ps_broker(PsBrokerConfig {
        broker_id: 1,
        srv: ps1.clone(),
        ps_listener: ps1_l,
        partitions: vec![HostedRange {
            id: 1,
            mode: OpenMode::Create,
        }],
        sm_addr: &sm_addr,
        pm_addr: &b1_pm_proxy_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    })
    .await;
    let ctx2 = start_ps_broker(PsBrokerConfig {
        broker_id: 2,
        srv: ps2.clone(),
        ps_listener: ps2_l,
        partitions: vec![],
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-b",
    })
    .await;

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

    // 1. Live partitioned PS-1's local serving grant MUST be expired.
    assert!(
        ctx1.kv.as_ref().unwrap().get(&k).await.is_err(),
        "partitioned old PS-1 must reject reads after grant expiry"
    );

    // 2. Delayed WAL append carrying old writer_token = 1 MUST fail with WriterFenced on EN!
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
        receipt_ttl_ms: 0,
    };
    let stale_open = stale_host
        .load_managed(
            &stale_map,
            Assignment {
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
            Some(ManagedOpen {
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
#[serial]
async fn automatic_failover_refuses_legacy_memory_and_no_spare() {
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
    let (pm, _pm_addr, pm_task) = start_failover_pm(
        tmp.path(),
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 80,
            heartbeat_timeout_ms: 400,
            grant_expiry_wait_ms: 400,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 200,
        },
    )
    .await;
    let s1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7961".into(),
    };
    let split = PartitionKey::new(1, "m");
    pm_exec(
        &pm,
        Change::Bootstrap {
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
                    managed_failover: false,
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
                    managed_failover: true,
                },
            ],
        },
    )
    .await;
    pm_exec(&pm, Change::Register(s1.clone())).await;
    for pid in [1u64, 2u64] {
        pm_exec(
            &pm,
            Change::Assign {
                partition: PartitionId(pid),
                expected_epoch: 0,
                server_id: s1.id,
                incarnation: s1.incarnation,
            },
        )
        .await;
        let op = pm.view().await.unwrap().catalog.pending[&pid].operation;
        let sess = Uuid::new_v4();
        pm_exec(
            &pm,
            Change::Claim {
                partition: PartitionId(pid),
                operation: op,
                session: sess,
                incarnation: s1.incarnation,
            },
        )
        .await;
        pm_exec(
            &pm,
            Change::Ready {
                session: sess,
                recovery: None,
                partition: PartitionId(pid),
                operation: op,
                epoch: 1,
                server_id: s1.id,
                incarnation: s1.incarnation,
            },
        )
        .await;
    }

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
    let cat = pm.view().await.unwrap().catalog;
    assert_eq!(cat.map.routes[&1].server_id, s1.id);
    assert_eq!(cat.map.routes[&2].server_id, s1.id);

    pm_task.abort();
    let _ = pm.stop().await;
    en.stop().await;
    sm.stop().await;
}

/// End-to-end CLI verification: when automatic failover criteria are not met
/// (`managed_failover = false` legacy generation + dead PS-1), an operator uses
/// `lsctl partition status`, `lsctl partition failover --mode external --wait`,
/// `lsctl partition set-managed`, and `lsctl partition register-server` to restore KV service.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn lsctl_manual_failover_restores_kv_service_when_auto_criteria_unmet() {
    ensure_test_ps_rpc_key();

    let tmp = tempfile::tempdir().unwrap();
    let kv_dir = tmp.path().join("kv-range-1");
    std::fs::create_dir_all(&kv_dir).unwrap();

    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "lsctl", true).await;
    let (pm, pm_addr, pm_task) = start_failover_pm(
        tmp.path(),
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 800,
            grant_expiry_wait_ms: 1_000,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 300,
        },
    )
    .await;

    let (ps1, ps1_l) = bind_ps_server(1).await;
    let (ps2, ps2_l) = bind_ps_server(2).await;
    pm_exec(
        &pm,
        Change::Bootstrap {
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
                managed_failover: false, // Automatic failover blocked!
            }],
        },
    )
    .await;
    pm_exec(&pm, Change::Register(ps1.clone())).await;

    // Register PS-2 through `lsctl partition register-server`!
    let lsctl = env!("CARGO_BIN_EXE_lsctl");
    let reg_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm_addr,
            "-o",
            "json",
            "partition",
            "register-server",
            "2",
            &ps2.endpoint,
            "--incarnation",
            &ps2.incarnation.to_string(),
        ])
        .output()
        .await
        .expect("run lsctl register-server");
    assert!(
        reg_out.status.success(),
        "lsctl register-server failed: {}",
        String::from_utf8_lossy(&reg_out.stderr)
    );

    pm_exec(
        &pm,
        Change::Assign {
            partition: PartitionId(1),
            expected_epoch: 0,
            server_id: ps1.id,
            incarnation: ps1.incarnation,
        },
    )
    .await;

    let ctx1 = start_ps_broker(PsBrokerConfig {
        broker_id: 1,
        srv: ps1.clone(),
        ps_listener: ps1_l,
        partitions: vec![HostedRange {
            id: 1,
            mode: OpenMode::Create,
        }],
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    })
    .await;
    let ctx2 = start_ps_broker(PsBrokerConfig {
        broker_id: 2,
        srv: ps2.clone(),
        ps_listener: ps2_l,
        partitions: vec![],
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-b",
    })
    .await;

    let k = Key::new(TableId(1), 1, "manual-key", "r");
    let rev1 = ctx1
        .kv
        .as_ref()
        .unwrap()
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "saved-before-crash")],
        )
        .await
        .unwrap();

    // Stop PS-1 -> because managed_failover = false, automatic failover MUST refuse!
    ctx1.stop().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while pm.failover_metrics().blocked_legacy_total == 0 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(80)).await;
    }

    // Operator inspects status via `lsctl partition status` (both table and json).
    let status_out = tokio::process::Command::new(lsctl)
        .args(["--pm-addr", &pm_addr, "-o", "json", "partition", "status"])
        .output()
        .await
        .expect("run lsctl partition status");
    assert!(
        status_out.status.success(),
        "lsctl status failed: {}",
        String::from_utf8_lossy(&status_out.stderr)
    );
    let status_json: serde_json::Value = serde_json::from_slice(&status_out.stdout).unwrap();
    assert_eq!(status_json["catalog"]["map"]["routes"]["1"]["server_id"], 1);

    // Operator executes one-command manual failover to PS-2 with isolation evidence and --wait!
    let fo_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm_addr,
            "-o",
            "json",
            "partition",
            "failover",
            "1",
            "--target",
            "2",
            "--mode",
            "external",
            "--wal-evidence",
            "PS-1 process stopped and isolated",
            "--manifest-evidence",
            "PS-1 stopped; exclusive local prefix",
            "--wait",
            "--timeout",
            "20",
        ])
        .output()
        .await
        .expect("run lsctl partition failover");
    assert!(
        fo_out.status.success(),
        "lsctl failover failed: stdout={} stderr={}",
        String::from_utf8_lossy(&fo_out.stdout),
        String::from_utf8_lossy(&fo_out.stderr)
    );
    let fo_json: serde_json::Value = serde_json::from_slice(&fo_out.stdout).unwrap();
    assert_eq!(fo_json["action"], "failover-external");
    assert_eq!(fo_json["target_server_id"], 2);
    assert_eq!(fo_json["target_epoch"], 2);
    assert_eq!(fo_json["waited_ready"], true);

    // Verify KV service is fully restored on PS-2 with 100% of acknowledged writes intact!
    let kv2 = ctx2.kv.as_ref().unwrap();
    let got = kv2.get(&k).await.unwrap().unwrap();
    assert_eq!(got.value.as_ref(), b"saved-before-crash");
    assert_eq!(got.revision, rev1);
    let rev2 = kv2
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "restored-by-lsctl")],
        )
        .await
        .unwrap();
    assert!(rev2 > rev1);

    // Operator can also enroll the restored range for automatic failover via `lsctl partition set-managed`!
    let enroll_out = tokio::process::Command::new(lsctl)
        .args([
            "--pm-addr",
            &pm_addr,
            "partition",
            "set-managed",
            "1",
            "true",
        ])
        .output()
        .await
        .expect("run lsctl set-managed");
    assert!(
        enroll_out.status.success(),
        "lsctl set-managed failed: {}",
        String::from_utf8_lossy(&enroll_out.stderr)
    );
    assert!(pm.view().await.unwrap().catalog.map.tables[&1][0].managed_failover);

    ctx2.stop().await;
    pm_task.abort();
    let _ = pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

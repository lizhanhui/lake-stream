//! Automatic Partition Server failover with pre-open two-store fencing E2E tests:
//! - Automatic enrollment and fenced recovery on a sole broker restarting at the same endpoint
//! - Abrupt PS power loss on both `JournalS3` and intact `S3` without manual `ConfirmIsolation`
//! - Asymmetric PM-only partition fencing a live old PS across WAL (`WriterFenced`) and object store
//! - Negative safety refusals: legacy generations, `StorageClass::Memory`, and no-spare blocking

#[path = "partition_auto_failover/fixtures.rs"]
mod fixtures;
#[path = "partition_auto_failover/lsctl.rs"]
mod lsctl;
#[path = "partition_auto_failover/restart.rs"]
mod restart;

use std::sync::Arc;
use std::time::Duration;

use client::{AppendEntryInput, ClusterClient};
use common::config::{ExtentNodeConfig, FailoverConfig};
use common::types::{ExtentPolicy, StorageClass, TimestampType};
use extent_node::ExtentNode;
use partition_api::control::{Change, Exclusion, PartitionSpec, Server};
use partition_api::{Assignment, PartitionId, PartitionKey, RangePartition, TableId};
use partition_client::{Key, Mutation, PartitionClient};
use partition_server::{HostConfig, ManagedOpen, WalStorageClass};
use serial_test::serial;
use tokio::net::TcpListener;
use uuid::Uuid;

use self::fixtures::{
    PsBrokerConfig, failover_config, start_en_pair, start_failover_pm, start_isolated_raft_sm,
    start_ps_broker, wait_en_alive,
};
use crate::helpers::{TEST_CLUSTER_ID, ensure_test_ps_rpc_key};
use crate::support::{self, wait_for_grants};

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

async fn pm_exec(pm: &support::DisposablePm, change: Change) {
    pm.exec(change).await;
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
    let (pm, pm_addr) = start_failover_pm(tmp.path(), failover_config(), vec![]).await;

    let ps1_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps2_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps3_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    let ctx1 = start_ps_broker(PsBrokerConfig {
        broker_id: 1,
        ps_listener: ps1_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class,
        domain: "az-a",
    })
    .await;
    let ctx2 = start_ps_broker(PsBrokerConfig {
        broker_id: 2,
        ps_listener: ps2_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class,
        domain: "az-a",
    })
    .await;
    let ctx3 = start_ps_broker(PsBrokerConfig {
        broker_id: 3,
        ps_listener: ps3_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class,
        domain: "az-b",
    })
    .await;
    let ps1 = ctx1.partition_identity().clone();
    let ps2 = ctx2.partition_identity().clone();
    let ps3 = ctx3.partition_identity().clone();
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

    wait_for_grants(&ctx1, &[(1, 1)]).await;
    wait_for_grants(&ctx2, &[(2, 1)]).await;

    // Write acknowledged rows + idempotent receipt to Range 1 (key < "m") and Range 2 (key >= "m").
    let kv2: PartitionClient = ctx2.kv.clone();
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
        let cat = pm.view().await.catalog;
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
        if tokio::time::Instant::now() >= deadline {
            panic!(
                "automatic PS failover ({wal_class:?}) timed out; metrics={:?}",
                pm.failover_metrics().await
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    wait_for_grants(&ctx3, &[(1, 2)]).await;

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
    pm.stop().await;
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
    let (pm, pm_addr) = start_failover_pm(tmp.path(), failover_config(), vec![]).await;

    // Controllable TCP proxy between Broker 1 and PM to simulate asymmetric PM-only partition,
    // immediately severing both new accepts AND existing pooled TCP connections when cut.
    let (allow_b1_pm_tx, allow_b1_pm_rx) = tokio::sync::watch::channel(true);
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b1_pm_proxy_addr = proxy_listener.local_addr().unwrap().to_string();
    let proxy_task = {
        let allow_rx = allow_b1_pm_rx.clone();
        let target = pm.lifecycle_addr.clone();
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = proxy_listener.accept().await {
                if !*allow_rx.borrow() {
                    drop(inbound);
                    continue;
                }
                let target = target.clone();
                let mut conn_rx = allow_rx.clone();
                tokio::spawn(async move {
                    if let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await {
                        tokio::select! {
                            _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                            _ = conn_rx.changed() => {}
                        }
                    }
                });
            }
        })
    };

    let ps1_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ps2_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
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
    let ctx1 = start_ps_broker(PsBrokerConfig {
        broker_id: 1,
        ps_listener: ps1_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &b1_pm_proxy_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    })
    .await;
    let ctx2 = start_ps_broker(PsBrokerConfig {
        broker_id: 2,
        ps_listener: ps2_l,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-b",
    })
    .await;
    let ps1 = ctx1.partition_identity().clone();
    let ps2 = ctx2.partition_identity().clone();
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

    wait_for_grants(&ctx1, &[(1, 1)]).await;
    let k = Key::new(TableId(1), 1, "asym-key", "r");
    let rev1 = ctx1
        .kv
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(k.clone(), "before-partition")],
        )
        .await
        .unwrap();

    // Cut ONLY Broker 1 <-> PM while Broker 1 stays 100% ALIVE with live EN & object store access!
    let _ = allow_b1_pm_tx.send(false);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(25);
    let stream_id = loop {
        let cat = pm.view().await.catalog;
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

    wait_for_grants(&ctx2, &[(1, 2)]).await;

    // 1. Live partitioned PS-1's local serving grant MUST be expired.
    assert!(
        ctx1.kv.get(&k).await.is_err(),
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
    let stale_map = pm.view().await.catalog.map;
    let stale_host = HostConfig {
        server: ps1.clone(),
        listen: ps1.endpoint.clone(),
        replication_factor: 2,
        max_in_flight: 1,
        keepalive_ms: 2_000,
        concurrency: 8,
        l0_flush_interval_secs: 0,
        storage_class: WalStorageClass::JournalS3,
        failure_domain: "az-a".into(),
        capacity_ranges: 8,
        receipt_ttl_ms: 0,
        slatedb: partition_server::SlateDbConfig::default(),
        db_cache: None,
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
    let kv2 = &ctx2.kv;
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
    pm.stop().await;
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
    let (pm, _pm_addr) = start_failover_pm(
        tmp.path(),
        FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 80,
            heartbeat_timeout_ms: 400,
            grant_expiry_wait_ms: 400,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 200,
        },
        vec![],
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
        let op = pm.view().await.catalog.pending[&pid].operation;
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
        let m = pm.failover_metrics().await;
        if m["blocked_legacy_total"].as_u64().unwrap_or(0) >= 1
            && m["blocked_no_spare_total"].as_u64().unwrap_or(0) >= 1
        {
            assert!(m["blocked_partitions"].get("1").is_some());
            assert!(m["blocked_partitions"].get("2").is_some());
            assert_eq!(m["recovery_attempts_total"].as_u64(), Some(0));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected blocked_legacy & blocked_no_spare metrics, got {m:?}"
        );
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let cat = pm.view().await.catalog;
    assert_eq!(cat.map.routes[&1].server_id, s1.id);
    assert_eq!(cat.map.routes[&2].server_id, s1.id);

    pm.stop().await;
    en.stop().await;
    sm.stop().await;
}

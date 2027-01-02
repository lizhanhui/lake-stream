use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use common::config::{PartitionRangeConfig, PartitionTableConfig, PartitionWalClass};
use partition_api::control::{
    CatalogSnapshot, Change, Exclusion, PartitionSpec, PmReply, PmRequest, TransferKind,
};
use partition_api::fb_codec::pm::{decode_control_reply, decode_control_request};
use partition_api::{PartitionId, RangePartition, TableId};
use partition_client::{Key, Mutation};
use partition_server::WalStorageClass;
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep, timeout};
use url::Url;
use uuid::Uuid;

use super::fixtures::{
    PsBrokerConfig, failover_config, start_en_pair, start_failover_pm, start_isolated_raft_sm,
    start_ps_broker,
};
use super::{bind_ps_server, pm_exec};
use crate::helpers::ensure_test_ps_rpc_key;
use crate::support;

fn layout(root: &Path) -> PartitionTableConfig {
    PartitionTableConfig {
        id: 1,
        base_url: Url::from_directory_path(root.join("kv"))
            .unwrap()
            .to_string(),
        storage_class: PartitionWalClass::JournalS3,
        replication_factor: 2,
        ranges: vec![PartitionRangeConfig {
            id: 1,
            lower: None,
            upper: None,
        }],
    }
}

enum Fault {
    LoseReplies(oneshot::Sender<()>),
    PauseClaim(oneshot::Sender<()>, oneshot::Receiver<()>),
}

async fn pm_proxy(listener: TcpListener, target: String, fault: Fault) {
    let mut fault = Some(fault);
    let mut ready = false;
    let mut lost_claim = false;
    let mut drop_claim_read = false;
    while let Ok((mut incoming, _)) = listener.accept().await {
        let size = incoming.read_u32().await.unwrap();
        let mut data = vec![0; size as usize];
        incoming.read_exact(&mut data).await.unwrap();
        let request = decode_control_request(&data).unwrap().request;
        if drop_claim_read && matches!(request, PmRequest::Directory { .. }) {
            drop_claim_read = false;
            continue;
        }
        if ready
            && matches!(request, PmRequest::Directory { .. })
            && let Some(Fault::LoseReplies(tx)) = fault.take()
        {
            assert!(lost_claim && !drop_claim_read);
            tx.send(()).unwrap();
            continue;
        }
        let mut upstream = TcpStream::connect(&target).await.unwrap();
        upstream.write_u32(size).await.unwrap();
        upstream.write_all(&data).await.unwrap();
        let size = upstream.read_u32().await.unwrap();
        data.resize(size as usize, 0);
        upstream.read_exact(&mut data).await.unwrap();
        if let PmRequest::Publish { command, .. } = request
            && matches!(
                decode_control_reply(&data).unwrap(),
                PmReply::Outcome(Ok(_))
            )
        {
            match command.change {
                Change::Ready { .. } => ready = true,
                // Commit Claim, then lose both its reply and the next readback.
                Change::Claim { .. }
                    if matches!(fault, Some(Fault::LoseReplies(_))) && !lost_claim =>
                {
                    lost_claim = true;
                    drop_claim_read = true;
                    continue;
                }
                Change::Claim { .. } if matches!(fault, Some(Fault::PauseClaim(..))) => {
                    if let Some(Fault::PauseClaim(claimed, resume)) = fault.take() {
                        claimed.send(()).unwrap();
                        resume.await.unwrap();
                    }
                }
                _ => {}
            }
        }
        incoming.write_u32(size).await.unwrap();
        incoming.write_all(&data).await.unwrap();
    }
}

async fn start_owner(
    ps_listener: TcpListener,
    sm_addr: &str,
    pm_addr: &str,
    pm_lifecycle_addr: &str,
    pm: &support::DisposablePm,
) -> (Arc<BrokerContext>, CatalogSnapshot) {
    let endpoint = ps_listener.local_addr().unwrap().to_string();
    let cfg = PsBrokerConfig {
        broker_id: 1,
        ps_listener,
        sm_addr,
        pm_addr,
        pm_lifecycle_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    };
    let boot = async {
        let ctx = start_ps_broker(cfg).await;
        // A published route alone does not guarantee the local grant is active yet.
        while ctx.hosted_status().is_empty() {
            sleep(Duration::from_millis(50)).await;
        }
        ctx
    };
    let ctx = match timeout(Duration::from_secs(25), boot).await {
        Ok(ctx) => ctx,
        Err(_) => panic!(
            "PS {endpoint} not serving: {:?}",
            pm.failover_metrics().await
        ),
    };
    let catalog = pm.view().await.catalog;
    let route = &catalog.map.routes[&1];
    let server = &catalog.map.servers[&route.server_id];
    assert_eq!(ctx.hosted_status(), [(1, route.epoch)]);
    assert_eq!(server.endpoint, endpoint);
    assert_eq!(server.incarnation, route.incarnation);
    assert_eq!(catalog.map.enrolled[&server.id], catalog.sessions[&1]);
    (ctx, catalog)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn automatic_ps_enrollment_recovers_on_same_endpoint() {
    ensure_test_ps_rpc_key();
    let tmp = tempfile::tempdir().unwrap();
    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "restart", true).await;
    let table = layout(tmp.path());
    let failover = failover_config();
    let grant_wait = Duration::from_millis(failover.grant_expiry_wait_ms);
    let (pm, pm_addr) = start_failover_pm(tmp.path(), failover, vec![table]).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap().to_string();
    let (lost, read_lost) = oneshot::channel();
    let proxy_task = tokio::spawn(pm_proxy(
        proxy,
        pm.lifecycle_addr.clone(),
        Fault::LoseReplies(lost),
    ));
    let (first, before) = start_owner(listener, &sm_addr, &pm_addr, &proxy_addr, &pm).await;
    timeout(Duration::from_secs(1), read_lost)
        .await
        .unwrap()
        .unwrap();
    let source = &before.map.routes[&1];
    assert_eq!(source.epoch, 1);
    assert_eq!(before.writer_tokens[&1], 1);
    assert!(!source.generation.is_nil());

    let key = Key::new(TableId(1), 1, "restart", "r");
    let kv = &first.kv;
    let ack = kv
        .write_batch(Uuid::new_v4(), &[Mutation::put(key.clone(), "before")])
        .await
        .unwrap();
    let row = kv.get(&key).await.unwrap().unwrap();
    assert_eq!(row.revision, ack);
    assert_eq!(row.value.as_ref(), b"before");
    first.stop().await;
    assert!(first.hosted_status().is_empty());
    drop(first);
    proxy_task.abort();

    // Rebinding the only endpoint must not bypass the old serving grant or either storage fence.
    let listener = TcpListener::bind(addr).await.unwrap();
    let restart = Instant::now();
    let (second, after) = start_owner(listener, &sm_addr, &pm_addr, &pm.lifecycle_addr, &pm).await;
    assert!(restart.elapsed() >= grant_wait);
    let target = &after.map.routes[&1];
    assert!(target.server_id > source.server_id);
    assert_ne!(target.incarnation, source.incarnation);
    assert_ne!(after.sessions[&1], before.sessions[&1]);
    assert!(!after.map.enrolled.contains_key(&source.server_id));
    assert_eq!(after.map.tables, before.map.tables);
    assert_eq!(target.generation, source.generation);
    assert_eq!(target.epoch, source.epoch + 1);
    let writer_token = after.writer_tokens[&1];
    assert_eq!(writer_token, before.writer_tokens[&1] + 1);

    let transfer = &after.transfers[&1];
    assert_eq!(transfer.kind, TransferKind::Failover);
    assert_eq!(&transfer.source, source);
    assert_eq!(transfer.source_session, before.sessions[&1]);
    assert_eq!(&transfer.target, target);
    assert_eq!(transfer.target_writer_token, writer_token);
    assert_eq!(
        transfer.exclusion,
        Some(Exclusion::AutoFencing { writer_token })
    );
    let fence = transfer.wal_fence.as_ref().unwrap();
    assert_eq!(fence.writer_token, writer_token);
    assert!(fence.sealed_epoch > fence.previous_epoch);
    assert!(fence.committed_end > 0);
    assert_eq!(after.recovery_floors[&1], fence.committed_end);
    let recovery = transfer.recovery.as_ref().unwrap();
    assert_eq!(recovery.stream_id, fence.stream_id);
    assert_eq!(recovery.previous_epoch, fence.previous_epoch);
    assert_eq!(recovery.sealed_epoch, fence.sealed_epoch);
    assert_eq!(recovery.committed_end, fence.committed_end);
    assert_eq!(recovery.writer_token, writer_token);
    assert_eq!(recovery.manifest_writer_epoch, writer_token);
    assert_eq!(recovery.manifest_compactor_epoch, writer_token);
    assert!(recovery.revision >= ack);

    let kv = &second.kv;
    let recovered = kv.get(&key).await.unwrap().unwrap();
    assert_eq!(recovered.revision, ack);
    assert_eq!(recovered.value, row.value);
    let next = kv
        .write_batch(Uuid::new_v4(), &[Mutation::put(key.clone(), "after")])
        .await
        .unwrap();
    assert!(next > ack);
    let updated = kv.get(&key).await.unwrap().unwrap();
    assert_eq!(updated.revision, next);
    assert_eq!(updated.value.as_ref(), b"after");

    second.stop().await;
    pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn idle_broker_creates_retargeted_first_assignment_after_startup() {
    ensure_test_ps_rpc_key();
    let tmp = tempfile::tempdir().unwrap();
    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "late", true).await;
    let (pm, pm_addr) = start_failover_pm(tmp.path(), failover_config(), vec![]).await;
    let (first, _unused) = bind_ps_server(1).await;
    pm_exec(&pm, Change::Register(first.clone())).await;
    let cfg = PsBrokerConfig {
        broker_id: 1,
        ps_listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-b",
    };
    let ctx = start_ps_broker(cfg).await;
    assert!(ctx.hosted_status().is_empty());
    let target = ctx.partition_identity();
    let partition = PartitionId(1);
    let table = TableId(1);
    let range = RangePartition {
        id: partition,
        table,
        lower: None,
        upper: None,
    };
    let spec = PartitionSpec {
        range,
        generation: Uuid::new_v4(),
        binding: Url::from_directory_path(tmp.path().join("late"))
            .unwrap()
            .to_string(),
        managed_failover: true,
    };
    let bootstrap = Change::Bootstrap {
        table,
        partitions: vec![spec],
    };
    pm_exec(&pm, bootstrap).await;
    let assign = Change::Assign {
        partition,
        expected_epoch: 0,
        server_id: first.id,
        incarnation: first.incarnation,
    };
    pm_exec(&pm, assign).await;
    let operation = pm.view().await.catalog.pending[&1].operation;
    let retarget = Change::RetargetPending {
        partition,
        operation,
        expected_target: first.id,
        new_target: target.id,
        new_incarnation: target.incarnation,
    };
    pm_exec(&pm, retarget).await;
    timeout(Duration::from_secs(10), async {
        while ctx.hosted_status() != [(1, 1)] {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("late epoch-one assignment did not activate");
    let catalog = pm.view().await.catalog;
    assert_eq!(catalog.writer_tokens[&1], 2);
    assert_eq!(catalog.map.routes[&1].epoch, 1);
    assert_eq!(catalog.map.routes[&1].server_id, target.id);
    let key = Key::new(table, 1, "late", "row");
    ctx.kv
        .put(Uuid::new_v4(), key, "value".into())
        .await
        .unwrap();
    ctx.stop().await;
    pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn conflicting_provisioning_is_never_adopted_or_recreated_after_claim() {
    ensure_test_ps_rpc_key();
    let tmp = tempfile::tempdir().unwrap();
    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "blocked", true).await;
    let table = layout(tmp.path());
    let (pm, pm_addr) = start_failover_pm(tmp.path(), failover_config(), vec![table]).await;
    let spec = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(specs) = pm.view().await.catalog.map.tables.get(&1) {
                break specs[0].clone();
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    let root = Url::parse(&spec.binding)
        .unwrap()
        .to_file_path()
        .unwrap()
        .join("partition");
    fs::create_dir_all(&root).unwrap();
    fs::write(root.join("binding.json"), b"orphan").unwrap();
    let mut addr = "127.0.0.1:0".to_owned();
    for (epoch, reason) in [
        (1, "generation prefix occupied"),
        (2, "missing database manifest"),
    ] {
        let ps_listener = TcpListener::bind(&addr).await.unwrap();
        addr = ps_listener.local_addr().unwrap().to_string();
        let cfg = PsBrokerConfig {
            broker_id: 1,
            ps_listener,
            sm_addr: &sm_addr,
            pm_addr: &pm_addr,
            pm_lifecycle_addr: &pm.lifecycle_addr,
            wal_class: WalStorageClass::JournalS3,
            domain: "az-a",
        };
        let ctx = start_ps_broker(cfg).await;
        let wait_blocked = timeout(Duration::from_secs(15), async {
            loop {
                let c = pm.view().await.catalog;
                assert!(c.map.routes.is_empty());
                if let Some(p) = c.pending.get(&1)
                    && p.session.is_some()
                    && p.assignment.epoch == epoch
                    && pm.failover_metrics().await["blocked_partitions"]["1"]
                        .as_str()
                        .is_some_and(|r| r.contains("provisioning blocked") && r.contains(reason))
                {
                    assert_eq!(p.writer_token, epoch);
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        if wait_blocked.is_err() {
            panic!("missing blocked reason: {:?}", pm.failover_metrics().await);
        }
        assert!(ctx.hosted_status().is_empty());
        assert_eq!(fs::read(root.join("binding.json")).unwrap(), b"orphan");
        assert!(
            !root.join("provisioning.json").exists(),
            "attempted to provision an occupied generation"
        );
        ctx.stop().await;
    }
    pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn shutdown_finishes_a_committed_initial_claim_before_draining() {
    ensure_test_ps_rpc_key();
    let tmp = tempfile::tempdir().unwrap();
    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "drain", true).await;
    let (pm, pm_addr) =
        start_failover_pm(tmp.path(), failover_config(), vec![layout(tmp.path())]).await;
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap().to_string();
    let (claimed, rx) = oneshot::channel();
    let (resume, gate) = oneshot::channel();
    let proxy_task = tokio::spawn(pm_proxy(
        proxy,
        pm.lifecycle_addr.clone(),
        Fault::PauseClaim(claimed, gate),
    ));
    let ps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ps_listener.local_addr().unwrap();
    let cfg = PsBrokerConfig {
        broker_id: 1,
        ps_listener,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &proxy_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    };
    let ctx = start_ps_broker(cfg).await;
    timeout(Duration::from_secs(10), rx).await.unwrap().unwrap();
    let stopping = tokio::spawn(async move { ctx.stop().await });
    // The listener closes after the drain flag is set but before load jobs are joined.
    let listener = timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(listener) = TcpListener::bind(addr).await {
                break listener;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    resume.send(()).unwrap();
    stopping.await.unwrap();
    proxy_task.abort();
    let c = pm.view().await.catalog;
    assert!(c.map.routes.is_empty());
    assert!(c.pending[&1].session.is_some());
    let root = Url::parse(&c.map.tables[&1][0].binding)
        .unwrap()
        .to_file_path()
        .unwrap()
        .join("partition");
    assert!(
        root.join("binding.json").exists(),
        "shutdown abandoned the initial claim"
    );
    let (owner, recovered) =
        start_owner(listener, &sm_addr, &pm_addr, &pm.lifecycle_addr, &pm).await;
    assert_eq!(recovered.map.routes[&1].epoch, 2);
    assert_eq!(
        recovered.transfers[&1]
            .wal_fence
            .as_ref()
            .unwrap()
            .writer_token,
        2
    );
    owner.stop().await;
    pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn sole_broker_mqtt_converges_without_deadlock_and_sql_fencing_closes_ps_ranges() {
    ensure_test_ps_rpc_key();
    let tmp = tempfile::tempdir().unwrap();
    let (sm, sm_addr) = start_isolated_raft_sm(tmp.path()).await;
    let (en1, en2) = start_en_pair(tmp.path(), &sm_addr, "sole", true).await;
    let (pm, pm_addr) =
        start_failover_pm(tmp.path(), failover_config(), vec![layout(tmp.path())]).await;

    // Wait for PM to commit the configured MQTT table layout with zero enrolled servers yet.
    timeout(Duration::from_secs(5), async {
        while !pm.view().await.catalog.map.tables.contains_key(&1) {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("PM did not bootstrap table 1");
    assert!(pm.view().await.catalog.map.routes.is_empty());

    // Start the sole broker and immediately start MqttServer without manual Assign or pre-waiting.
    let ps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = PsBrokerConfig {
        broker_id: 1,
        ps_listener,
        sm_addr: &sm_addr,
        pm_addr: &pm_addr,
        pm_lifecycle_addr: &pm.lifecycle_addr,
        wal_class: WalStorageClass::JournalS3,
        domain: "az-a",
    };
    let ctx = start_ps_broker(cfg).await;
    let mqtt = protocol_mqtt::MqttServer::start_with_context(mqtt_listener, ctx.clone())
        .await
        .expect("sole-broker MqttServer must converge without deadlock");

    // Auto-placed range serves retained writes through the routed KV client.
    timeout(Duration::from_secs(15), async {
        while ctx.hosted_status() != [(1, 1)] {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("sole broker did not receive auto-placed range 1");
    let retained = mqtt.retained_store();
    retained
        .put_or_delete(
            "sole/topic",
            bytes::Bytes::from_static(b"converged"),
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        retained
            .get("sole/topic")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"converged"
    );

    // PM broker incarnation fencing must stop PS placement/admission and close hosted ranges.
    let local = ctx.registry.local();
    let pm_broker = pm.broker_client();
    let now_ms = pm_broker.cluster_now().await.unwrap();
    let takeover_adv = partition_api::broker::BrokerAdvertisement {
        host: "127.0.0.1".into(),
        kafka_port: 0,
        mqtt_port: 0,
        mesh_port: 0,
        ps_endpoint: String::new(),
        sqs_enabled: false,
        rack: String::new(),
    };
    pm_broker
        .register(
            Uuid::new_v4(),
            now_ms + 30_000,
            Uuid::new_v4(),
            Some(local.broker_id),
            Some(partition_api::broker::Peer {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
            }),
            local.incarnation_id + 1,
            takeover_adv,
        )
        .await
        .unwrap();
    let _ = ctx.registry.refresh_now().await;
    assert!(!ctx.registry.is_registered_alive());
    timeout(Duration::from_secs(5), async {
        while !ctx.hosted_status().is_empty() {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("PM broker fencing must retire hosted PS ranges");

    // Closing protocol server and context after fencing is idempotent.
    mqtt.stop().await;
    ctx.stop().await;
    ctx.stop().await;

    pm.stop().await;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

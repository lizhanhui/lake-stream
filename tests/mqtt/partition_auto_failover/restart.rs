use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_kv::{Key, Mutation};
use common::config::{PartitionRangeConfig, PartitionTableConfig, PartitionWalClass};
use partition_api::TableId;
use partition_api::control::{Change, Exclusion, PmReply, PmRequest, Server, TransferKind};
use partition_api::fb_codec::pm::{decode_control_reply, decode_control_request};
use partition_manager::{Catalog, PartitionManager};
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
use crate::helpers::ensure_test_ps_rpc_key;

// Let Ready commit, then lose the grant readback while heartbeats still succeed.
async fn lose_grant_read(listener: TcpListener, target: String, lost: oneshot::Sender<()>) {
    let mut lost = Some(lost);
    let mut ready = false;
    while let Ok((mut incoming, _)) = listener.accept().await {
        let size = incoming.read_u32().await.unwrap();
        let mut data = vec![0; size as usize];
        incoming.read_exact(&mut data).await.unwrap();
        let request = decode_control_request(&data).unwrap().request;
        if ready
            && matches!(request, PmRequest::Directory { .. })
            && let Some(tx) = lost.take()
        {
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
            && matches!(command.change, Change::Ready { .. })
            && matches!(
                decode_control_reply(&data).unwrap(),
                PmReply::Outcome(Ok(_))
            )
        {
            ready = true;
        }
        incoming.write_u32(size).await.unwrap();
        incoming.write_all(&data).await.unwrap();
    }
}

async fn start_owner(
    ps_listener: TcpListener,
    sm_addr: &str,
    pm_addr: &str,
    pm: &PartitionManager,
) -> (Arc<BrokerContext>, Catalog) {
    let endpoint = ps_listener.local_addr().unwrap().to_string();
    let cfg = PsBrokerConfig {
        broker_id: 1,
        srv: Server::default(),
        ps_listener,
        partitions: vec![],
        sm_addr,
        pm_addr,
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
    let ctx = timeout(Duration::from_secs(25), boot)
        .await
        .unwrap_or_else(|_| panic!("PS {endpoint} not serving: {:?}", pm.failover_metrics()));
    let catalog = pm.view().await.unwrap().catalog;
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
    let table = PartitionTableConfig {
        id: 1,
        base_url: Url::from_directory_path(tmp.path().join("kv"))
            .unwrap()
            .to_string(),
        storage_class: PartitionWalClass::JournalS3,
        replication_factor: 2,
        ranges: vec![PartitionRangeConfig {
            id: 1,
            lower: None,
            upper: None,
        }],
    };
    let failover = failover_config();
    let grant_wait = Duration::from_millis(failover.grant_expiry_wait_ms);
    let (pm, pm_addr, pm_task) = start_failover_pm(tmp.path(), failover, vec![table]).await;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy.local_addr().unwrap().to_string();
    let (lost, read_lost) = oneshot::channel();
    let proxy_task = tokio::spawn(lose_grant_read(proxy, pm_addr.clone(), lost));
    let (first, before) = start_owner(listener, &sm_addr, &proxy_addr, &pm).await;
    timeout(Duration::from_secs(1), read_lost)
        .await
        .unwrap()
        .unwrap();
    let source = &before.map.routes[&1];
    assert_eq!(source.epoch, 1);
    assert_eq!(before.writer_tokens[&1], 1);
    assert!(!source.generation.is_nil());

    let key = Key::new(TableId(1), 1, "restart", "r");
    let kv = first.kv.as_ref().unwrap();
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
    let (second, after) = start_owner(listener, &sm_addr, &pm_addr, &pm).await;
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

    let kv = second.kv.as_ref().unwrap();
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
    pm_task.abort();
    pm.stop().await.unwrap();
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

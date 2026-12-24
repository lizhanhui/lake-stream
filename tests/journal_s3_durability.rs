//! End-to-end integration tests for `StorageClass::JournalS3` backed by
//! `components/journal` (Linux `io_uring` `WriteFixed` + `O_DIRECT` + `RWF_DSYNC`).
//!
//! Uses embedded single-node OpenRaft + RocksDB StreamManager and `file://`
//! object store — zero external MySQL or S3 required.

use std::net::TcpListener as StdTcpListener;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, MetadataBackendKind, RaftPeerConfig, StreamManagerConfig};
use common::types::{ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::time::sleep;

fn alloc_local_port() -> u16 {
    use std::sync::atomic::AtomicU16;
    // Use distinct non-overlapping port ranges per call to prevent parallel tests
    // in the same process from racing on ephemeral kernel port reuse.
    static NEXT_PORT: AtomicU16 = AtomicU16::new(24000);
    for _ in 0..2000 {
        let candidate = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if candidate < 60000 && StdTcpListener::bind(("127.0.0.1", candidate)).is_ok() {
            return candidate;
        }
    }
    let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap().port()
}

async fn start_raft_sm(dir: &Path) -> (StreamManager, String) {
    let rpc_port = alloc_local_port();
    let raft_port = alloc_local_port();
    let cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: rpc_port,
        advertise_ip: "127.0.0.1".into(),
        metadata_backend: MetadataBackendKind::Raft,
        raft: common::config::RaftConfig {
            raft_node_id: 1,
            raft_port,
            raft_data_dir: dir.join("sm-raft").to_string_lossy().to_string(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: format!("127.0.0.1:{raft_port}"),
                rpc_addr: format!("127.0.0.1:{rpc_port}"),
            }],
            raft_heartbeat_interval_ms: 100,
            raft_election_timeout_min_ms: 300,
            raft_election_timeout_max_ms: 600,
            ..Default::default()
        },
        controller_interval_ms: 250,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let sm = StreamManager::start(cfg).await;
    let addr = sm.addr().to_string();
    // Wait briefly for single-node Raft leader election.
    sleep(Duration::from_millis(500)).await;
    (sm, addr)
}

fn make_en_config(
    node_id: &str,
    port: u16,
    az: &str,
    sm_addr: &str,
    s3_dir: &Path,
    journal_path: Option<&Path>,
) -> ExtentNodeConfig {
    ExtentNodeConfig {
        node_id: node_id.to_string(),
        availability_zone: az.to_string(),
        placement_group: "pg-1".to_string(),
        bind_ip: "127.0.0.1".into(),
        port,
        advertise_ip: "127.0.0.1".into(),
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms: 2000,
        replication_timeout_ms: 3000,
        object_storage: common::config::ObjectStorageConfig {
            object_store_url: format!("file://{}", s3_dir.display()),
            s3_namespace: "journal-test".into(),
            s3_compression: "none".into(),
            ..Default::default()
        },
        flush_interval_secs: 300,
        journal_path: journal_path
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_default(),
        journal_size_bytes: 8 * 1024 * 1024, // 8 MiB ring for fast tests
        journal_io_depth: 32,
        journal_max_batch_bytes: 128 * 1024,
        journal_direct_io: true,
        ..ExtentNodeConfig::default()
    }
}

async fn wait_nodes_alive(sm_addr: &str, expected: usize) {
    let sm = StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    for _ in 0..40 {
        if let Ok(nodes) = sm.describe_node(None).await {
            let alive = nodes
                .iter()
                .filter(|n| n.state == common::types::NodeState::Alive)
                .count();
            if alive >= expected {
                return;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {expected} Alive ExtentNodes");
}

fn journal_writes(en: &ExtentNode) -> u64 {
    en.store()
        .journal()
        .map_or(0, |j| j.stats().writes_total.load(Ordering::Relaxed))
}

#[tokio::test]
async fn memory_and_s3_never_write_journal_and_journals3_only_primary_writes() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path()).await;

    let mut nodes = Vec::new();
    for i in 1..=3usize {
        let port = alloc_local_port();
        let jpath = tmp.path().join(format!("en{i}.ring"));
        let cfg = make_en_config(
            &format!("en-{i}"),
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            Some(&jpath),
        );
        nodes.push(ExtentNode::start(cfg).await);
    }
    wait_nodes_alive(&sm_addr, 3).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let policy = ExtentPolicy::default();

    // 1. Memory + S3 streams must write ZERO records to any local journal.
    for (name, sc) in [
        ("mem-stream", StorageClass::Memory),
        ("s3-stream", StorageClass::S3),
    ] {
        let sid = sm
            .create_stream(
                name,
                3,
                sc,
                common::types::TimestampType::LogAppendTime,
                policy,
            )
            .await
            .unwrap();
        sm.wait_stream_ready(sid, sm.request_timeout())
            .await
            .unwrap();
        for seq in 0..25u64 {
            cluster
                .append(sid, Bytes::from(format!("{name}-{seq}")))
                .await
                .unwrap();
        }
    }
    for en in &nodes {
        assert_eq!(
            journal_writes(en),
            0,
            "Memory and S3 streams must never write to local journal"
        );
    }

    // 2. JournalS3 RF=3 stream: ONLY the Primary writes to its local journal;
    //    both Secondaries write 0 records to their journals.
    let jsid = sm
        .create_stream(
            "journal-rf3",
            3,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            policy,
        )
        .await
        .unwrap();
    let (_, _, pri_addr) = sm
        .wait_stream_ready(jsid, sm.request_timeout())
        .await
        .unwrap();
    for node in &nodes {
        assert_eq!(
            journal_writes(node),
            u64::from(node.addr().to_string() == pri_addr),
            "activation must wait for exactly one primary marker before any append"
        );
    }
    for seq in 0..30u64 {
        cluster
            .append(jsid, Bytes::from(format!("j-rec-{seq}")))
            .await
            .unwrap();
    }

    let mut primary_writes = 0u64;
    let mut secondary_writes = 0u64;
    for en in &nodes {
        let w = journal_writes(en);
        if en.addr().to_string() == pri_addr {
            primary_writes = w;
        } else {
            secondary_writes += w;
        }
    }
    assert!(
        primary_writes >= 31,
        "Primary must journal InitExtent + all 30 appends (got {primary_writes})"
    );
    assert_eq!(
        secondary_writes, 0,
        "Secondaries must NEVER write JournalS3 records to local disk"
    );

    // Verify all 30 records are readable.
    let records = cluster.read(jsid, Offset(0), 64).await.unwrap();
    assert_eq!(records.len(), 30);
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), format!("j-rec-{i}").as_bytes());
    }

    for en in nodes {
        en.stop().await;
    }
}

#[tokio::test]
async fn rf1_journals3_abrupt_crash_and_restart_recovers_all_acked_records_to_s3() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path()).await;

    let port = alloc_local_port();
    let jpath = tmp.path().join("en1-rf1.ring");
    let cfg = make_en_config("en-1", port, "az-1", &sm_addr, &s3_dir, Some(&jpath));
    let en = ExtentNode::start(cfg.clone()).await;
    wait_nodes_alive(&sm_addr, 1).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = sm
        .create_stream(
            "fin-rf1",
            1,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();

    const N: u64 = 80;
    for seq in 0..N {
        let res = cluster
            .append(sid, Bytes::from(format!("tx-rf1-{seq:04}")))
            .await
            .unwrap();
        assert_eq!(res.offset.0, seq);
    }

    // Simulate abrupt power loss / SIGKILL (no graceful stop, no S3 flush!).
    en.kill();
    sleep(Duration::from_millis(150)).await;

    // Restart ExtentNode on the same port and same local journal ring file.
    let en_restarted = ExtentNode::start(cfg).await;
    wait_nodes_alive(&sm_addr, 1).await;

    // Trigger epoch seal (either client-driven or controller-driven) and verify RPO = 0.
    let (new_ep, _) = sm.seal(sid, ep1).await.unwrap();
    assert!(new_ep.0 > ep1.0);

    // Wait for S3 flush of the journal-recovered extent so cold read works cleanly.
    let mut flushed = false;
    for _ in 0..120 {
        let exts = sm
            .describe_stream(sid, 10, sm.request_timeout())
            .await
            .unwrap();
        if exts
            .iter()
            .any(|e| e.extent_id == 1 && e.state == ExtentState::Flushed && e.end_offset == N)
        {
            flushed = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        flushed,
        "recovered RF=1 JournalS3 extent must flush durably to S3 with end_offset={N}"
    );

    // Append post-recovery records at new epoch and verify full log 0..N+5!
    for seq in N..N + 5 {
        cluster
            .append(sid, Bytes::from(format!("tx-rf1-{seq:04}")))
            .await
            .unwrap();
    }

    let mut read_back = Vec::new();
    let mut cursor = 0u64;
    while cursor < N + 5 {
        let batch = cluster.read(sid, Offset(cursor), 32).await.unwrap();
        assert!(!batch.is_empty(), "premature EOF at offset {cursor}");
        for r in batch {
            assert_eq!(r.offset.0, cursor);
            assert_eq!(r.payload.as_ref(), format!("tx-rf1-{cursor:04}").as_bytes());
            read_back.push(r.offset.0);
            cursor += 1;
        }
    }
    assert_eq!(read_back.len() as u64, N + 5);

    en_restarted.stop().await;
}

/// Relay EN traffic except rollover notifications. Never ACK a dropped update:
/// the primary must retain its journal pins until the simulated power loss.
async fn block_rollover_updates(
    sm_addr: &str,
) -> (
    String,
    tokio::sync::mpsc::Receiver<u32>,
    tokio::task::JoinHandle<()>,
) {
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use rpc::frame::VariableHeader;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_util::codec::{FramedRead, FramedWrite};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let upstream = sm_addr.to_owned();
    let (blocked, rx) = tokio::sync::mpsc::channel(1);
    let proxy = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let (node, _) = listener.accept().await.unwrap();
            let manager = TcpStream::connect(&upstream).await.unwrap();
            let blocked = blocked.clone();
            connections.spawn(async move {
                let (node_rx, mut node_tx) = node.into_split();
                let (mut sm_rx, sm_tx) = manager.into_split();
                let mut requests = FramedRead::new(node_rx, FrameCodec);
                let mut upstream = FramedWrite::new(sm_tx, FrameCodec);
                let forward = async {
                    while let Some(Ok(frame)) = requests.next().await {
                        if let VariableHeader::UpdateExtentImmutable { new_extent_id, .. } =
                            &frame.variable_header
                        {
                            let _ = blocked.try_send(new_extent_id.0);
                        } else if upstream.send(frame).await.is_err() {
                            break;
                        }
                    }
                };
                tokio::select! {
                    _ = forward => {}
                    _ = tokio::io::copy(&mut sm_rx, &mut node_tx) => {}
                }
            });
        }
    });
    (addr, rx, proxy)
}

async fn start_rf3_nodes(dir: &Path, sm_addr: &str) -> (Vec<ExtentNodeConfig>, Vec<ExtentNode>) {
    let mut cfgs = Vec::new();
    let mut nodes = Vec::new();
    for i in 1..=3usize {
        let cfg = make_en_config(
            &format!("en-{i}"),
            alloc_local_port(),
            &format!("az-{i}"),
            sm_addr,
            &dir.join("s3"),
            Some(&dir.join(format!("en{i}-cluster.ring"))),
        );
        cfgs.push(cfg.clone());
        nodes.push(ExtentNode::start(cfg).await);
    }
    (cfgs, nodes)
}

#[derive(Clone, Copy)]
enum RestartOrder {
    Together,
    PrimaryFirst,
    PrimaryLast,
}

#[tokio::test]
async fn rf3_journals3_power_loss_recovers_unreported_autonomous_extents() {
    recover_unreported_extents(RestartOrder::Together).await;
}

#[tokio::test]
async fn rf3_journals3_primary_first_waits_for_unreachable_secondary() {
    recover_unreported_extents(RestartOrder::PrimaryFirst).await;
}

#[tokio::test]
async fn rf3_journals3_empty_secondaries_wait_for_journal_primary() {
    recover_unreported_extents(RestartOrder::PrimaryLast).await;
}

async fn recover_unreported_extents(order: RestartOrder) {
    use common::types::{ExtentId, NodeState};
    use tokio::time::timeout;

    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path()).await;
    let (proxy_addr, mut blocked, proxy) = block_rollover_updates(&sm_addr).await;
    let (cfgs, nodes) = start_rf3_nodes(tmp.path(), &proxy_addr).await;
    wait_nodes_alive(&sm_addr, 3).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let originals = sm.describe_node(None).await.unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = sm
        .create_stream(
            "unreported-rollovers",
            3,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                min_capacity: 64 * 1024,
                max_capacity: 64 * 1024,
                cache: 8,
                ..ExtentPolicy::default()
            },
        )
        .await
        .unwrap();
    let (_, epoch, primary) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();
    let primary_idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary)
        .unwrap();

    // Use the client's ACKs, not SM metadata, as the record of extent boundaries.
    const N: u64 = 37;
    let payload = |seq: u64| Bytes::from(vec![seq as u8; 4096]);
    let mut ranges = std::collections::BTreeMap::new();
    for seq in 0..N {
        let ack = cluster.append(sid, payload(seq)).await.unwrap();
        assert_eq!((ack.epoch, ack.offset), (epoch, Offset(seq)));
        ranges.entry(ack.extent_id.0).or_insert(seq..seq).end = seq + 1;
    }
    assert_eq!(ranges.keys().copied().collect::<Vec<_>>(), [1, 2, 3]);
    // Lifecycle RPCs are ordered: withholding E1 -> E2 also holds up E2 -> E3.
    let first = timeout(Duration::from_secs(5), blocked.recv())
        .await
        .expect("no rollover update intercepted");
    assert_eq!(first, Some(2));
    let before = sm
        .describe_stream(sid, 10, sm.request_timeout())
        .await
        .unwrap();
    assert_eq!(before.len(), 1, "unexpected metadata: {before:?}");
    assert_eq!(
        (before[0].extent_id, before[0].state),
        (1, ExtentState::Mutable)
    );
    assert!(std::fs::read_dir(&s3_dir).unwrap().next().is_none());

    drop(cluster);
    for node in nodes {
        node.kill();
    }
    proxy.abort();
    let _ = proxy.await;
    assert!(
        sm.seal(sid, epoch).await.is_err(),
        "must not seal from stale metadata alone"
    );

    // A missing secondary is not an affirmative UnknownStream. Conversely,
    // two empty secondaries cannot authorize truncation without the journal.
    let mut cfgs = cfgs;
    let last = match order {
        RestartOrder::Together => None,
        RestartOrder::PrimaryFirst => {
            cfgs.swap(0, primary_idx);
            cfgs.pop()
        }
        RestartOrder::PrimaryLast => Some(cfgs.remove(primary_idx)),
    };
    let mut restarted = Vec::new();
    for group in [cfgs, last.into_iter().collect()] {
        if group.is_empty() {
            continue;
        }
        for mut cfg in group {
            cfg.stream_manager_addrs = vec![sm_addr.clone()];
            restarted.push(ExtentNode::start(cfg).await);
        }
        // Alive alone can still refer to a pre-crash incarnation.
        timeout(Duration::from_secs(10), async {
            loop {
                let current = sm.describe_node(None).await.unwrap();
                if restarted.iter().all(|en| {
                    let addr = en.addr().to_string();
                    let old = originals.iter().find(|n| n.addr == addr).unwrap();
                    current.iter().any(|node| {
                        node.addr == addr
                            && node.incarnation_id != old.incarnation_id
                            && node.state == NodeState::Alive
                            && node.journal_enabled
                    })
                }) {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("restarted replicas did not re-register");
        if restarted.len() < 3 {
            assert!(
                sm.seal(sid, epoch).await.is_err(),
                "premature seal on partial restart"
            );
            let pending = sm
                .describe_stream(sid, 10, sm.request_timeout())
                .await
                .unwrap();
            assert_eq!(pending.len(), 1, "premature allocation: {pending:?}");
            let tail = &pending[0];
            assert_eq!(
                (tail.epoch, tail.extent_id, tail.state, tail.end_offset),
                (epoch, 1, ExtentState::Mutable, before[0].end_offset)
            );
            assert!(std::fs::read_dir(&s3_dir).unwrap().next().is_none());
        }
    }
    let (new_epoch, _) = sm.seal(sid, epoch).await.unwrap();
    assert!(new_epoch.0 > epoch.0);

    let mut extents = sm
        .describe_stream(sid, 10, sm.request_timeout())
        .await
        .unwrap();
    for _ in 0..120 {
        if extents
            .iter()
            .filter(|e| e.state == ExtentState::Flushed)
            .count()
            == ranges.len()
        {
            break;
        }
        sleep(Duration::from_millis(100)).await;
        extents = sm
            .describe_stream(sid, 10, sm.request_timeout())
            .await
            .unwrap();
    }
    extents.sort_by_key(|e| e.extent_id);
    assert_eq!(extents.len(), ranges.len() + 1, "{extents:?}");
    let successor = extents.pop().unwrap();
    assert_eq!(
        (
            successor.epoch,
            successor.extent_id,
            successor.state,
            successor.start_offset
        ),
        (new_epoch, 4, ExtentState::Mutable, N)
    );

    // Read the actual objects by SM key with a fresh cache, not the replayed RAM copies.
    let reader = extent_node::s3_reader::S3ReadCache::default();
    let s3 = restarted[0].store().s3_client().unwrap();
    let mut cursor = 0;
    for (extent, (id, range)) in extents.iter().zip(ranges) {
        assert_eq!(
            (extent.epoch, extent.extent_id, extent.state),
            (epoch, id, ExtentState::Flushed)
        );
        assert_eq!(extent.start_offset..extent.end_offset, range);
        let key = extent
            .s3_key
            .as_deref()
            .expect("missing flushed object key");
        let records = reader
            .read_extent_by_key(s3.as_ref(), key, sid, ExtentId(id), range.start, N as u32)
            .await
            .unwrap();
        assert_eq!(records.len() as u64, range.end - range.start);
        for record in records {
            assert_eq!(record.offset, Offset(cursor));
            assert_eq!(record.payload, payload(cursor));
            cursor += 1;
        }
    }
    assert_eq!(cursor, N);
    let fresh = ClusterClient::connect(&sm_addr).await.unwrap();
    let next = fresh.append(sid, payload(N)).await.unwrap();
    assert_eq!(
        (next.epoch, next.extent_id, next.offset),
        (new_epoch, ExtentId(4), Offset(N))
    );

    for en in restarted {
        en.stop().await;
    }
}

#[tokio::test]
async fn rf3_journals3_full_cluster_power_loss_recovers_all_acked_records() {
    let tmp = TempDir::new().unwrap();
    std::fs::create_dir_all(tmp.path().join("s3")).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path()).await;
    let (cfgs, nodes) = start_rf3_nodes(tmp.path(), &sm_addr).await;
    wait_nodes_alive(&sm_addr, 3).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = sm
        .create_stream(
            "fin-rf3",
            3,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();

    const N: u64 = 100;
    for seq in 0..N {
        let res = cluster
            .append(sid, Bytes::from(format!("tx-rf3-{seq:04}")))
            .await
            .unwrap();
        assert_eq!(res.offset.0, seq);
    }

    // Simulate simultaneous full-cluster power loss: kill ALL 3 ExtentNodes at once!
    for en in nodes {
        en.kill();
    }
    sleep(Duration::from_millis(200)).await;

    // Reboot all 3 ExtentNodes with their local journal files.
    let mut restarted = Vec::new();
    for cfg in cfgs {
        restarted.push(ExtentNode::start(cfg).await);
    }
    wait_nodes_alive(&sm_addr, 3).await;

    // Seal epoch 1: Secondary RAM is empty on all nodes, so SM must fall back to
    // the Primary's `recovered_from_journal: true` response and recover all N records!
    let (new_ep, _) = sm.seal(sid, ep1).await.unwrap();
    assert!(new_ep.0 > ep1.0);

    let mut flushed = false;
    for _ in 0..60 {
        let exts = sm
            .describe_stream(sid, 10, sm.request_timeout())
            .await
            .unwrap();
        if exts
            .iter()
            .any(|e| e.extent_id == 1 && e.state == ExtentState::Flushed && e.end_offset == N)
        {
            flushed = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        flushed,
        "full-cluster reboot must recover and flush all {N} ACKed RF=3 JournalS3 records to S3"
    );

    // Verify byte-for-byte read-back across 0..N + post-recovery appends!
    for seq in N..N + 10 {
        cluster
            .append(sid, Bytes::from(format!("tx-rf3-{seq:04}")))
            .await
            .unwrap();
    }

    let mut cursor = 0u64;
    while cursor < N + 10 {
        let batch = cluster.read(sid, Offset(cursor), 32).await.unwrap();
        assert!(!batch.is_empty(), "premature EOF at offset {cursor}");
        for r in batch {
            assert_eq!(r.offset.0, cursor);
            assert_eq!(r.payload.as_ref(), format!("tx-rf3-{cursor:04}").as_bytes());
            cursor += 1;
        }
    }

    for en in restarted {
        en.stop().await;
    }
}

#[tokio::test]
async fn rf3_journals3_second_outage_recovers_unwritten_successor() {
    second_outage(false).await;
}

#[tokio::test]
async fn rf3_journals3_second_outage_refuses_lost_successor_journal() {
    second_outage(true).await;
}

async fn second_outage(lose_primary_journal: bool) {
    let tmp = TempDir::new().unwrap();
    std::fs::create_dir_all(tmp.path().join("s3")).unwrap();
    let (_sm, addr) = start_raft_sm(tmp.path()).await;
    let (cfgs, mut nodes) = start_rf3_nodes(tmp.path(), &addr).await;
    wait_nodes_alive(&addr, 3).await;
    let sm = StreamClient::connect(&addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let sid = sm
        .create_stream(
            "empty-successor",
            3,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, mut epoch, _) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();
    let client = ClusterClient::connect(&addr).await.unwrap();
    for i in 0..32u8 {
        assert_eq!(
            client
                .append(sid, Bytes::from(vec![i]))
                .await
                .unwrap()
                .offset,
            Offset(i.into())
        );
    }
    drop(client);
    for round in 1..=2 {
        let old = sm.describe_node(None).await.unwrap();
        let lost = if round == 2 && lose_primary_journal {
            // The same SM boundary can hide a real ACK. Only the primary's
            // disk distinguishes this case from an unwritten successor.
            let (_, current, primary) = sm
                .wait_stream_ready(sid, sm.request_timeout())
                .await
                .unwrap();
            assert_eq!(current, epoch);
            let client = ClusterClient::connect(&addr).await.unwrap();
            let ack = client
                .append(sid, Bytes::from_static(b"must not truncate"))
                .await
                .unwrap();
            assert_eq!((ack.epoch, ack.offset), (epoch, Offset(32)));
            Some(primary)
        } else {
            None
        };
        for node in nodes.drain(..) {
            node.kill();
        }
        sleep(Duration::from_millis(150)).await;
        for mut cfg in cfgs.iter().cloned() {
            if lost.as_ref() == Some(&cfg.advertise_addr()) {
                cfg.journal_path = tmp
                    .path()
                    .join("replacement.ring")
                    .to_string_lossy()
                    .into_owned();
            }
            nodes.push(ExtentNode::start(cfg).await);
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let now = sm.describe_node(None).await.unwrap();
                if old.len() == 3
                    && old.iter().all(|o| {
                        now.iter().any(|n| {
                            n.addr == o.addr
                                && n.journal_enabled
                                && n.incarnation_id != o.incarnation_id
                        })
                    })
                {
                    break;
                }
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        if lost.is_some() {
            assert!(tmp.path().join("replacement.ring").exists());
            assert!(
                sm.seal(sid, epoch).await.is_err(),
                "replacement journal must not prove emptiness"
            );
            let rows = sm
                .describe_stream(sid, 10, sm.request_timeout())
                .await
                .unwrap();
            assert!(
                rows.iter()
                    .any(|e| e.epoch == epoch && e.state == ExtentState::Mutable)
            );
            assert!(rows.iter().all(|e| e.epoch.0 <= epoch.0));
            for node in nodes {
                node.stop().await;
            }
            return;
        }
        let next = sm
            .seal(sid, epoch)
            .await
            .unwrap_or_else(|e| panic!("seal after outage {round}: {e}"));
        assert!(next.0.0 > epoch.0);
        assert_eq!(sm.seal(sid, epoch).await.unwrap(), next);
        epoch = next.0;
    }
    let client = ClusterClient::connect(&addr).await.unwrap();
    let ack = client
        .append(sid, Bytes::from_static(b"next"))
        .await
        .unwrap();
    assert_eq!((ack.epoch, ack.offset), (epoch, Offset(32)));
    for node in nodes {
        node.stop().await;
    }
}

#[tokio::test]
async fn rf3_journals3_single_primary_crash_and_rejoin_fails_over_and_reconciles_journal() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path()).await;

    let mut cfgs = Vec::new();
    let mut nodes: Vec<Option<ExtentNode>> = Vec::new();
    for i in 1..=3usize {
        let port = alloc_local_port();
        let jpath = tmp.path().join(format!("en{i}-single.ring"));
        let cfg = make_en_config(
            &format!("en-{i}"),
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            Some(&jpath),
        );
        cfgs.push(cfg.clone());
        nodes.push(Some(ExtentNode::start(cfg).await));
    }
    wait_nodes_alive(&sm_addr, 3).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = sm
        .create_stream(
            "fin-rf3-single",
            3,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, pri_addr) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();

    const N: u64 = 60;
    for seq in 0..N {
        cluster
            .append(sid, Bytes::from(format!("single-{seq:04}")))
            .await
            .unwrap();
    }

    // Kill ONLY the Primary while both Secondaries remain alive in RAM.
    let victim_idx = nodes
        .iter()
        .position(|n| n.as_ref().unwrap().addr().to_string() == pri_addr)
        .expect("primary index");
    nodes[victim_idx].take().unwrap().kill();

    // Fail over via surviving Secondaries (while Primary is still down).
    let (ep2, new_pri) = sm.seal(sid, ep1).await.unwrap();
    assert!(ep2.0 > ep1.0);
    assert_ne!(new_pri, pri_addr);

    // Wait for Secondary DR flush to S3 to complete.
    let mut flushed = false;
    for _ in 0..60 {
        let exts = sm
            .describe_stream(sid, 10, sm.request_timeout())
            .await
            .unwrap();
        if exts
            .iter()
            .any(|e| e.extent_id == 1 && e.state == ExtentState::Flushed && e.end_offset == N)
        {
            flushed = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(flushed, "surviving Secondary must DR-flush extent 1 to S3");

    // Append post-failover records on the new Primary.
    for seq in N..N + 15 {
        cluster
            .append(sid, Bytes::from(format!("single-{seq:04}")))
            .await
            .unwrap();
    }

    // Restart the killed old Primary on its same journal file -> post-Connect
    // reconciliation observes epoch already advanced & extent 1 Flushed, and
    // unpins cleanly without corrupting or duplicating any data.
    nodes[victim_idx] = Some(ExtentNode::start(cfgs[victim_idx].clone()).await);
    wait_nodes_alive(&sm_addr, 3).await;
    sleep(Duration::from_millis(600)).await;

    let mut cursor = 0u64;
    while cursor < N + 15 {
        let batch = cluster.read(sid, Offset(cursor), 32).await.unwrap();
        assert!(!batch.is_empty(), "premature EOF at offset {cursor}");
        for r in batch {
            assert_eq!(r.offset.0, cursor);
            assert_eq!(r.payload.as_ref(), format!("single-{cursor:04}").as_bytes());
            cursor += 1;
        }
    }

    for en in nodes.into_iter().flatten() {
        en.stop().await;
    }
}

#[tokio::test]
async fn quiet_stream_proactively_reclaimed_when_hot_stream_wraps_ring_multiple_times() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path()).await;

    let port = alloc_local_port();
    let jpath = tmp.path().join("en-reclaim-4m.ring");
    let mut cfg = make_en_config("en-1", port, "az-1", &sm_addr, &s3_dir, Some(&jpath));
    // Small 4 MiB ring + time-based flush completely disabled (`0`): ONLY proactive
    // journal tail reclamation can unpin the quiet stream before wrap-around.
    cfg.journal_size_bytes = 4 * 1024 * 1024;
    cfg.journal_max_batch_bytes = 128 * 1024;
    cfg.flush_interval_secs = 0;

    let en = ExtentNode::start(cfg.clone()).await;
    wait_nodes_alive(&sm_addr, 1).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let hot_policy = ExtentPolicy {
        min_capacity: 512 * 1024,
        max_capacity: 512 * 1024,
        ..ExtentPolicy::default()
    };

    // Stream A: quiet JournalS3 stream — writes 5 small records at LSN 0, then stays idle forever.
    let quiet_sid = sm
        .create_stream(
            "quiet-tail-stream",
            1,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            hot_policy,
        )
        .await
        .unwrap();
    sm.wait_stream_ready(quiet_sid, sm.request_timeout())
        .await
        .unwrap();

    // Stream C: the cleaner must copy its marker instead of sealing or discarding it.
    let empty_sid = sm
        .create_stream(
            "empty-idle-stream",
            1,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            hot_policy,
        )
        .await
        .unwrap();
    let (_, empty_epoch, _) = sm
        .wait_stream_ready(empty_sid, sm.request_timeout())
        .await
        .unwrap();

    const QUIET_COUNT: u64 = 5;
    for seq in 0..QUIET_COUNT {
        cluster
            .append(quiet_sid, Bytes::from(format!("quiet-{seq:02}")))
            .await
            .unwrap();
    }

    // Stream B: hot JournalS3 stream — writes > 10 MiB (> 2.5x the 4 MiB ring) with ZERO RingFull errors.
    let hot_sid = sm
        .create_stream(
            "hot-wrap-stream",
            1,
            StorageClass::JournalS3,
            common::types::TimestampType::LogAppendTime,
            hot_policy,
        )
        .await
        .unwrap();
    let (_, hot_ep1, _) = sm
        .wait_stream_ready(hot_sid, sm.request_timeout())
        .await
        .unwrap();

    const HOT_COUNT: u64 = 350;
    const HOT_PAYLOAD_LEN: usize = 32 * 1024; // 350 * 32 KiB = 11.2 MiB (> 2.8x 4 MiB ring)
    for seq in 0..HOT_COUNT {
        let mut payload = vec![(seq % 251) as u8; HOT_PAYLOAD_LEN];
        payload[..8].copy_from_slice(&seq.to_le_bytes());
        cluster
            .append(hot_sid, Bytes::from(payload))
            .await
            .unwrap_or_else(|e| {
                panic!("hot stream append {seq} failed (expected 0 ResourceExhausted errors): {e}")
            });
    }

    // Verify proactive reclaim fired and quiet Stream A's extent 1 was sealed & flushed to S3.
    let reclaim_triggers = en
        .store()
        .journal()
        .unwrap()
        .stats()
        .reclaim_triggers_total
        .load(Ordering::Relaxed);
    assert!(
        reclaim_triggers >= 1,
        "proactive journal reclaim must have triggered at least once"
    );

    let mut quiet_flushed = false;
    for _ in 0..60 {
        let exts = sm
            .describe_stream(quiet_sid, 10, sm.request_timeout())
            .await
            .unwrap();
        if exts.iter().any(|e| {
            e.extent_id == 1 && e.state == ExtentState::Flushed && e.end_offset == QUIET_COUNT
        }) {
            quiet_flushed = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        quiet_flushed,
        "quiet Stream A extent 1 must be proactively sealed and flushed to S3 despite flush_interval_secs=0"
    );

    assert!(
        en.store()
            .journal()
            .unwrap()
            .stats()
            .relocated_markers_total
            .load(Ordering::Relaxed)
            >= 2
    );
    // Cleaning must not change the logical extent or epoch.
    let empty_exts = sm
        .describe_stream(empty_sid, 10, sm.request_timeout())
        .await
        .unwrap();
    assert_eq!(empty_exts.len(), 1);
    assert_eq!(empty_exts[0].state, ExtentState::Mutable);
    assert_eq!(empty_exts[0].end_offset, 0);
    assert_eq!(empty_exts[0].epoch, empty_epoch);

    // Abrupt crash + restart -> 100% of Stream A and Stream B records must survive (RPO = 0).
    en.kill();
    sleep(Duration::from_millis(150)).await;
    let en2 = ExtentNode::start(cfg).await;
    wait_nodes_alive(&sm_addr, 1).await;

    // The retained empty marker must be sufficient to seal without repair.
    let (next_empty, _) = sm.seal(empty_sid, empty_epoch).await.unwrap();
    assert!(next_empty.0 > empty_epoch.0);
    // Trigger epoch recovery on hot Stream B so its final mutable extent replays from journal to S3.
    let (hot_ep2, _) = sm.seal(hot_sid, hot_ep1).await.unwrap();
    assert!(hot_ep2.0 > hot_ep1.0);

    // Wait for journal recovery on Stream B's final mutable extent to finish flushing or serving.
    let cluster2 = ClusterClient::connect(&sm_addr).await.unwrap();
    for seq in 0..QUIET_COUNT {
        let recs = cluster2.read(quiet_sid, Offset(seq), 1).await.unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].offset.0, seq);
        assert_eq!(
            recs[0].payload.as_ref(),
            format!("quiet-{seq:02}").as_bytes()
        );
    }

    let mut hot_cursor = 0u64;
    let mut retries = 0usize;
    while hot_cursor < HOT_COUNT {
        match cluster2.read(hot_sid, Offset(hot_cursor), 16).await {
            Ok(batch) if !batch.is_empty() => {
                for r in batch {
                    assert_eq!(r.offset.0, hot_cursor);
                    assert_eq!(r.payload.len(), HOT_PAYLOAD_LEN);
                    assert_eq!(&r.payload[..8], &hot_cursor.to_le_bytes());
                    assert_eq!(r.payload[8], (hot_cursor % 251) as u8);
                    hot_cursor += 1;
                }
            }
            _ if retries < 60 => {
                retries += 1;
                sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("failed to read hot stream at offset {hot_cursor} after crash: {e}"),
            Ok(_) => panic!("premature EOF on hot stream at offset {hot_cursor} after crash"),
        }
    }

    en2.stop().await;
}

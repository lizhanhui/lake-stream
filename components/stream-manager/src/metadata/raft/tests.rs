use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

use super::RaftMetadataBackend;
use crate::metadata::raft::fb::lake_stream::sm_raft as fb;
use crate::peer::client::PeerClientPool;
use crate::peer::codec::encode_propose_cmd_resp;

/// P2-2 regression: when peer 1 returns a `LeaderHint(peer2)` and peer 2
/// returns `ProposeCmdResp { ok: false, error_msg }`, `propose_via_peer`
/// must return peer 2's exact error message immediately with 1 hint RPC.
#[tokio::test]
async fn propose_via_peer_propagates_error_from_leader_hint_hop() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = l1.local_addr().unwrap().to_string();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = l2.local_addr().unwrap().to_string();

    let peer2_hits = Arc::new(AtomicUsize::new(0));
    let peer2_hits_srv = Arc::clone(&peer2_hits);

    let addr2_for_hint = addr2.clone();
    let t1 = tokio::spawn(async move {
        let (sock, _) = l1.accept().await.unwrap();
        let (r, w) = sock.into_split();
        let mut fr = FramedRead::new(r, LengthDelimitedCodec::new());
        let mut fw = FramedWrite::new(w, LengthDelimitedCodec::new());
        if let Some(Ok(buf)) = fr.next().await {
            let env = flatbuffers::root::<fb::PeerEnvelope>(&buf).unwrap();
            let resp = encode_propose_cmd_resp(
                env.peer_req_id(),
                false,
                None,
                Some(&addr2_for_hint),
                0,
                None,
            );
            let _ = fw.send(resp).await;
        }
    });

    let t2 = tokio::spawn(async move {
        let (sock, _) = l2.accept().await.unwrap();
        let (r, w) = sock.into_split();
        let mut fr = FramedRead::new(r, LengthDelimitedCodec::new());
        let mut fw = FramedWrite::new(w, LengthDelimitedCodec::new());
        if let Some(Ok(buf)) = fr.next().await {
            peer2_hits_srv.fetch_add(1, Ordering::Relaxed);
            let env = flatbuffers::root::<fb::PeerEnvelope>(&buf).unwrap();
            let resp = encode_propose_cmd_resp(
                env.peer_req_id(),
                false,
                None,
                None,
                0,
                Some("deterministic reject from hinted leader"),
            );
            let _ = fw.send(resp).await;
        }
    });

    let pool = PeerClientPool::new(Duration::from_secs(2));
    let err = RaftMetadataBackend::propose_via_peer(
        &pool,
        "127.0.0.1:1",
        &addr1,
        1,
        b"dummy-cmd",
        Duration::from_secs(2),
    )
    .await
    .expect_err("hinted peer error must propagate");
    assert!(
        err.to_string()
            .contains("deterministic reject from hinted leader"),
        "expected exact hinted peer error, got: {err}"
    );
    assert_eq!(peer2_hits.load(Ordering::Relaxed), 1);

    let _ = t1.await;
    let _ = t2.await;
}

/// Deterministic regression for `4c6386a8`: when a Raft Leader has live
/// quorum but no fresh quorum acknowledgement (e.g., immediately after
/// leader election before the first heartbeat ack, or after lease expiry
/// with periodic heartbeats suppressed), `ReadPolicy::LeaseRead` fails
/// immediately with `QuorumNotEnough`, whereas `ensure_linearizable_lease`
/// broadcasts an on-demand fallback heartbeat, recovers, and still fails
/// closed within `min(leader_lease, request_timeout)` once quorum is lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lease_read_fallback_recovers_stale_quorum_ack_and_fails_closed_boundedly() {
    use common::config::{MetadataBackendKind, RaftConfig, RaftPeerConfig, StreamManagerConfig};
    use common::types::{ExtentPolicy, StorageClass, TimestampType};
    use openraft::errors::{LinearizableReadError, RaftError};
    use openraft::raft::ReadPolicy;
    use tempfile::TempDir;

    use crate::{StreamManager, StreamManagerListeners};

    let dirs = [
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
        TempDir::new().unwrap(),
    ];
    let mut rpc_listeners = Vec::new();
    let mut peer_listeners = Vec::new();
    let mut peers = Vec::new();
    for node_id in 1..=3u64 {
        let rpc_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc_port = rpc_l.local_addr().unwrap().port();
        let peer_port = peer_l.local_addr().unwrap().port();
        peers.push(RaftPeerConfig {
            node_id,
            raft_addr: format!("127.0.0.1:{peer_port}"),
            rpc_addr: format!("127.0.0.1:{rpc_port}"),
        });
        rpc_listeners.push((rpc_port, rpc_l));
        peer_listeners.push((peer_port, peer_l));
    }

    let election_max_ms = 200u64;
    let request_timeout_ms = 500u64;
    let mut sms = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let node_id = (i + 1) as u64;
        let (rpc_port, rpc_l) = rpc_listeners.remove(0);
        let (peer_port, peer_l) = peer_listeners.remove(0);
        let cfg = StreamManagerConfig {
            bind_ip: "127.0.0.1".into(),
            port: rpc_port,
            advertise_ip: "127.0.0.1".into(),
            metadata_backend: MetadataBackendKind::Raft,
            request_timeout_ms,
            controller_interval_ms: 5_000,
            raft: RaftConfig {
                raft_node_id: node_id,
                raft_port: peer_port,
                raft_data_dir: dir.path().to_string_lossy().to_string(),
                raft_peers: peers.clone(),
                raft_heartbeat_interval_ms: 50,
                raft_election_timeout_min_ms: 120,
                raft_election_timeout_max_ms: election_max_ms,
                raft_snapshot_logs_threshold: 100,
            },
            ..StreamManagerConfig::default()
        };
        let sm = StreamManager::start_with_listeners(
            cfg,
            StreamManagerListeners {
                rpc: Some(rpc_l),
                peer: Some(peer_l),
                health: None,
            },
        )
        .await;
        sms.push(sm);
    }

    // Wait for a Raft leader to be elected.
    let elect_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let leader_idx = loop {
        if let Some(idx) = sms.iter().position(|sm| {
            sm.metadata_store()
                .raft_backend()
                .unwrap()
                .is_local_leader()
        }) {
            break idx;
        }
        assert!(
            tokio::time::Instant::now() < elect_deadline,
            "timed out waiting for 3-node Raft leader election"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let leader_sm = sms.remove(leader_idx);
    let leader_raft = leader_sm.metadata_store().raft_backend().unwrap();

    // Persist a stream so we can verify real linearizable reads.
    let (sid, _) = leader_raft
        .create_stream(
            "lease-fallback-stream",
            1,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            None,
        )
        .await
        .expect("create_stream on Raft leader");

    // Disable automatic elections on followers and periodic heartbeats on
    // the leader, then let `leader_lease` (`election_timeout_max = 200ms`)
    // expire while keeping both followers alive and reachable.
    for follower in &sms {
        follower
            .metadata_store()
            .raft_backend()
            .unwrap()
            .raft()
            .runtime_config()
            .elect(false);
    }
    leader_raft.raft().runtime_config().heartbeat(false);
    tokio::time::sleep(Duration::from_millis(election_max_ms + 60)).await;

    // 1. Confirm the stale-quorum-ack condition deterministically fails
    //    under `ReadPolicy::LeaseRead` with `QuorumNotEnough`.
    let legacy_err = leader_raft
        .raft()
        .get_local_read_linearizer(ReadPolicy::LeaseRead)
        .await
        .expect_err("ReadPolicy::LeaseRead must fail with QuorumNotEnough on stale lease");
    assert!(
        matches!(
            legacy_err,
            RaftError::APIError(LinearizableReadError::QuorumNotEnough(_))
        ),
        "expected QuorumNotEnough from ReadPolicy::LeaseRead, got: {legacy_err:?}"
    );

    // 2. Confirm `ensure_linearizable_lease` broadcasts an on-demand
    //    fallback heartbeat, obtains a quorum ack, and serves the read.
    let row = leader_raft
        .get_stream(sid)
        .await
        .expect("ensure_linearizable_lease must recover via fallback heartbeat")
        .expect("stream must exist");
    assert_eq!(row.stream_name, "lease-fallback-stream");

    // 3. Stop both followers (quorum lost), let the refreshed lease expire,
    //    and verify linearizable lease read fails closed boundedly.
    for follower in sms {
        follower.stop().await;
    }
    tokio::time::sleep(Duration::from_millis(election_max_ms + 60)).await;

    let t0 = std::time::Instant::now();
    let err = leader_raft
        .get_stream(sid)
        .await
        .expect_err("isolated leader without quorum must fail closed");
    let elapsed = t0.elapsed();
    assert!(
        err.to_string().contains("Raft lease read failed"),
        "unexpected error on quorum loss: {err}"
    );
    assert!(
        elapsed < Duration::from_millis(request_timeout_ms + 500),
        "quorum-loss lease read must fail boundedly, took {elapsed:?}"
    );

    leader_sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn topic_create_fence_rejects_untagged_and_closed_tokens_while_leaving_lower_open_usable() {
    use std::time::Duration;

    use common::config::{MetadataBackendKind, RaftConfig, RaftPeerConfig, StreamManagerConfig};
    use common::topic_fence::TopicCreateToken;
    use common::types::{ExtentPolicy, StorageClass, TimestampType};

    use crate::{StreamManager, StreamManagerListeners};

    let dir = tempfile::tempdir().unwrap();
    let rpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raft_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rpc_addr = rpc_listener.local_addr().unwrap().to_string();
    let raft_addr = raft_listener.local_addr().unwrap().to_string();
    let cfg = StreamManagerConfig {
        metadata_backend: MetadataBackendKind::Raft,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_data_dir: dir.path().to_string_lossy().to_string(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr,
                rpc_addr: rpc_addr.clone(),
            }],
            raft_heartbeat_interval_ms: 40,
            raft_election_timeout_min_ms: 120,
            raft_election_timeout_max_ms: 240,
            ..RaftConfig::default()
        },
        ..StreamManagerConfig::default()
    };
    let sm = StreamManager::start_with_listeners(
        cfg,
        StreamManagerListeners {
            rpc: Some(rpc_listener),
            peer: Some(raft_listener),
            health: None,
        },
    )
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sm
            .metadata_store()
            .raft_backend()
            .unwrap()
            .raft()
            .current_leader()
            .await
            == Some(1)
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "SM leader timeout");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let cc = client::ClusterClient::new(vec![rpc_addr]);
    let ns = [0x42u8; 16];
    let tok1 = TopicCreateToken {
        namespace_id: ns,
        provision_seq: 1,
    };
    let tok2 = TopicCreateToken {
        namespace_id: ns,
        provision_seq: 2,
    };

    // 1. Untagged create in reserved `t/` namespace must be rejected.
    let untagged = cc
        .create_stream(
            "t/00000000-0000-0000-0000-000000000001/p/0",
            2,
            StorageClass::S3,
            TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await;
    assert!(untagged.is_err());

    // 2. Close higher sequence 2 while leaving sequence 1 open.
    cc.close_topic_creates(ns, 2).await.unwrap();
    // Idempotent second close succeeds.
    cc.close_topic_creates(ns, 2).await.unwrap();

    // Sequence 2 must be rejected.
    let closed_err = cc
        .create_topic_stream(
            "t/00000000-0000-0000-0000-000000000002/p/0",
            2,
            StorageClass::S3,
            TimestampType::CreateTime,
            ExtentPolicy::default(),
            tok2,
        )
        .await;
    assert!(closed_err.is_err());

    // Lower open sequence 1 must still succeed AND DescribeStreamResp returns immutable spec + token while Pending!
    let sid = cc
        .create_topic_stream(
            "t/00000000-0000-0000-0000-000000000001/p/0",
            2,
            StorageClass::S3,
            TimestampType::CreateTime,
            ExtentPolicy::default(),
            tok1,
        )
        .await
        .unwrap();
    let (desc_sid, spec_opt) = cc
        .describe_stream_spec_by_name("t/00000000-0000-0000-0000-000000000001/p/0")
        .await
        .unwrap();
    assert_eq!(desc_sid, sid);
    let spec = spec_opt.expect("DescribeStreamResp must carry StreamDescribeSpec while Pending");
    assert_eq!(spec.replication_factor, 2);
    assert_eq!(spec.storage_class, StorageClass::S3);
    assert_eq!(spec.timestamp_type, TimestampType::CreateTime);
    assert_eq!(spec.topic_token, Some(tok1));

    sm.stop().await;
}

//! Backend parity tests for PM broker metadata (MySQL vs 3-voter OpenRaft + RocksDB),
//! exercised directly and forwarded through followers before any Partition Server exists.

use std::sync::Arc;

use aws_lc_rs::digest;
use bytes::Bytes;
use partition_api::broker::{
    AbortVersionRequest, BeginVersionRequest, BootStatus, BrokerAdvertisement, BrokerCall,
    BrokerCaller, BrokerError, BrokerMutation, BrokerQuery, BrokerReply, BrokerResult,
    CommitVersionRequest, PutPartRequest, ReadBlobChunkRequest, RegistrationStatus, StagingKind,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};
use partition_manager::{ListenerScope, PartitionManager, serve_dual, serve_scoped};
use tokio::net::TcpListener;
use uuid::Uuid;

use super::leader;

/// Normalized externally observable summary compared across MySQL and Raft backends.
#[derive(Debug, PartialEq, Eq)]
pub struct BrokerRegistryTraceSummary {
    pub ttl_ms: u64,
    pub auto_id: i32,
    pub second_auto_id: i32,
    pub live_ids_after_two_boots: Vec<i32>,
    pub live_ids_after_stop: Vec<i32>,
    pub renewal_seq: u64,
    pub staged_version: u64,
    pub read_back_blob: Vec<u8>,
    pub placement_rev_before: u64,
    pub placement_rev_after: u64,
}

fn adv(host: &str, kafka_port: u16, mqtt_port: u16, sqs_enabled: bool) -> BrokerAdvertisement {
    BrokerAdvertisement {
        host: host.into(),
        kafka_port,
        mqtt_port,
        mesh_port: 9093,
        ps_endpoint: format!("{host}:7921"),
        sqs_enabled,
        rack: "az-a".into(),
    }
}

pub async fn exercise_broker_registry_and_staging(
    cluster: &str,
    mut nodes: Vec<PartitionManager>,
) -> BrokerRegistryTraceSummary {
    let leader_idx = leader(&nodes).await;
    let placement_rev_before = nodes[leader_idx].view().await.unwrap().catalog.map.revision;

    // Pick a follower endpoint to prove broker metadata works through forwarding before any PS exists.
    let follower_idx = (leader_idx + 1) % nodes.len();
    let follower_pm = Arc::new(nodes.remove(follower_idx));
    let general_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let general_addr = general_listener.local_addr().unwrap().to_string();
    let lifecycle_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lifecycle_addr = lifecycle_listener.local_addr().unwrap().to_string();
    let serve_task = tokio::spawn(serve_dual(
        general_listener,
        lifecycle_listener,
        Arc::clone(&follower_pm),
    ));

    let client = BrokerMetadataClient::new(Managers {
        cluster: cluster.into(),
        endpoints: vec![general_addr],
        lifecycle_endpoints: vec![lifecycle_addr],
    });

    // 1. Policy fetch via follower.
    let policy_res = client.get_policy().await.unwrap();
    assert_eq!(policy_res.policy.broker_ttl_ms, 10_000);
    let valid_until = client.next_valid_until_ms().await.unwrap();

    // 2. Auto-allocated first broker registration through follower (zero PS enrolled!).
    let boot1 = Uuid::new_v4();
    let req1 = Uuid::new_v4();
    let (reg1, replay1) = client
        .register(
            req1,
            valid_until,
            boot1,
            None,
            None,
            101,
            adv("10.0.0.1", 9092, 1883, true),
        )
        .await
        .unwrap();
    assert!(!replay1);
    assert_eq!(reg1.peer.broker_id, 1);
    assert_eq!(reg1.peer.incarnation_id, 101);

    // 3. Lost-ACK replay with exact same request_id returns original outcome marked replay.
    let (reg1_replay, is_replay) = client
        .register(
            req1,
            valid_until,
            boot1,
            None,
            None,
            101,
            adv("10.0.0.1", 9092, 1883, true),
        )
        .await
        .unwrap();
    assert!(is_replay);
    assert_eq!(reg1_replay, reg1);

    // 4. Reusing request_id with a different body fails with RequestMismatch.
    let mismatch = client
        .register(
            req1,
            valid_until,
            boot1,
            None,
            None,
            999,
            adv("10.0.0.1", 9092, 1883, true),
        )
        .await
        .unwrap_err();
    assert_eq!(
        mismatch,
        BrokerClientError::Broker(BrokerError::RequestMismatch)
    );

    // 5. LookupBoot returns Active(node).
    match client.lookup_boot(boot1).await.unwrap() {
        BootStatus::Active(rec) => {
            assert_eq!(rec.peer, reg1.peer);
            assert_eq!(rec.boot_id, boot1);
        }
        other => panic!("expected BootStatus::Active, got {other:?}"),
    }

    // 6. Configured ID takeover CAS: wrong observed_peer conflicts; exact predecessor succeeds.
    let boot1_takeover = Uuid::new_v4();
    let bad_takeover = client
        .register(
            Uuid::new_v4(),
            valid_until,
            boot1_takeover,
            Some(1),
            None,
            202,
            adv("10.0.0.1", 9092, 1883, true),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        bad_takeover,
        BrokerClientError::Broker(BrokerError::Conflict { .. })
    ));

    let (reg1_new, _) = client
        .register(
            Uuid::new_v4(),
            valid_until,
            boot1_takeover,
            Some(1),
            Some(reg1.peer),
            202,
            adv("10.0.0.1", 9092, 1883, true),
        )
        .await
        .unwrap();
    assert_eq!(reg1_new.peer.broker_id, 1);
    assert_eq!(reg1_new.peer.incarnation_id, 202);

    // Old incarnation is recorded dead and fenced on Renew/Stop!
    let old_death = client.death_and_now(reg1.peer).await.unwrap();
    assert!(old_death.died_at_ms.is_some());
    let old_renew_err = client
        .renew(Uuid::new_v4(), valid_until, reg1.peer, 1)
        .await
        .unwrap_err();
    assert_eq!(
        old_renew_err,
        BrokerClientError::Broker(BrokerError::Fenced)
    );
    let old_stop_err = client.stop_peer(reg1.peer).await.unwrap_err();
    assert_eq!(old_stop_err, BrokerClientError::Broker(BrokerError::Fenced));
    assert!(matches!(
        client.check_registration(reg1.peer).await.unwrap(),
        RegistrationStatus::Replaced {
            current_incarnation_id: 202,
            died_at_ms: Some(_),
        }
    ));

    // 7. Renew sequence monotonicity and same-sequence replay (no timestamp extension).
    let renew_req = Uuid::new_v4();
    let (r1, _) = client
        .renew(renew_req, valid_until, reg1_new.peer, 1)
        .await
        .unwrap();
    assert_eq!(r1.renewal_seq, 1);
    let (r1_same_seq, _) = client
        .renew(Uuid::new_v4(), valid_until, reg1_new.peer, 1)
        .await
        .unwrap();
    assert_eq!(r1_same_seq.committed_at_ms, r1.committed_at_ms);

    // 8. Second auto-allocated broker (SQS-only, kafka_port = 0).
    let (reg2, _) = client
        .register(
            Uuid::new_v4(),
            valid_until,
            Uuid::new_v4(),
            None,
            None,
            303,
            adv("10.0.0.2", 0, 0, true),
        )
        .await
        .unwrap();
    assert_eq!(reg2.peer.broker_id, 2);

    let live_two = client.list_live(None).await.unwrap();
    let live_ids_after_two_boots: Vec<i32> =
        live_two.peers.iter().map(|p| p.peer.broker_id).collect();
    assert_eq!(live_ids_after_two_boots, vec![1, 2]);

    // 9. Bounded version staging: BeginVersion -> PutPart (incl. duplicate & gap rejection) -> CommitVersion -> ReadBlobChunk.
    let chunk0 = b"hello-staged-part-0-";
    let chunk1 = b"world-staged-part-1";
    let mut full = Vec::new();
    full.extend_from_slice(chunk0);
    full.extend_from_slice(chunk1);
    let sha0: [u8; 32] = digest::digest(&digest::SHA256, chunk0)
        .as_ref()
        .try_into()
        .unwrap();
    let sha1: [u8; 32] = digest::digest(&digest::SHA256, chunk1)
        .as_ref()
        .try_into()
        .unwrap();
    let total_sha: [u8; 32] = digest::digest(&digest::SHA256, &full)
        .as_ref()
        .try_into()
        .unwrap();
    let owner_key = Bytes::from_static(b"cg-staged");

    let (BrokerResult::BeginVersion(bv), _) = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                owner_key: owner_key.clone(),
                kind: StagingKind::GroupSnapshot,
                base_version: 0,
                expected_records: 2,
                expected_bytes: full.len() as u64,
                coordinator_token: None,
                operation_id: None,
                is_create: false,
                default_filter: None,
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected BeginVersion");
    };
    let staged_version = bv.staged_version;

    // Non-sequential ordinal 1 before 0 must fail.
    let gap_err = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::PutPart(PutPartRequest {
                owner_key: owner_key.clone(),
                kind: StagingKind::GroupSnapshot,
                staged_version,
                ordinal: 1,
                records_in_part: 1,
                payload: Bytes::from_static(chunk1),
                payload_sha256: sha1,
                filters: Vec::new(),
            }),
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        gap_err,
        BrokerClientError::Broker(BrokerError::Invalid { .. })
    ));

    // Upload part 0, repeat part 0 idempotently, then upload part 1.
    for _ in 0..2 {
        let (BrokerResult::PutPart(pp), _) = client
            .mutate(
                BrokerCaller::Registered(reg1_new.peer),
                BrokerMutation::PutPart(PutPartRequest {
                    owner_key: owner_key.clone(),
                    kind: StagingKind::GroupSnapshot,
                    staged_version,
                    ordinal: 0,
                    records_in_part: 1,
                    payload: Bytes::from_static(chunk0),
                    payload_sha256: sha0,
                    filters: Vec::new(),
                }),
                None,
            )
            .await
            .unwrap()
        else {
            panic!("expected PutPart");
        };
        assert_eq!(pp.next_ordinal, 1);
    }

    let (BrokerResult::PutPart(pp1), _) = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::PutPart(PutPartRequest {
                owner_key: owner_key.clone(),
                kind: StagingKind::GroupSnapshot,
                staged_version,
                ordinal: 1,
                records_in_part: 1,
                payload: Bytes::from_static(chunk1),
                payload_sha256: sha1,
                filters: Vec::new(),
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected PutPart");
    };
    assert_eq!(pp1.next_ordinal, 2);

    let (BrokerResult::CommitVersion(cv), _) = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::CommitVersion(CommitVersionRequest {
                owner_key: owner_key.clone(),
                kind: StagingKind::GroupSnapshot,
                staged_version,
                base_version: 0,
                total_sha256: total_sha,
                coordinator_token: None,
                state_version: None,
                group_header: None,
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected CommitVersion");
    };
    assert_eq!(cv.committed_version, staged_version);

    // Read chunks back by immutable version.
    let mut read_back_blob = Vec::new();
    for ord in 0..2u32 {
        let BrokerResult::ReadBlobChunk(rc) = client
            .query(
                BrokerQuery::ReadBlobChunk(ReadBlobChunkRequest {
                    owner_key: owner_key.clone(),
                    kind: StagingKind::GroupSnapshot,
                    version: staged_version,
                    record_key: Bytes::new(),
                    field_tag: 0,
                    chunk_ordinal: ord,
                }),
                None,
            )
            .await
            .unwrap()
        else {
            panic!("expected ReadBlobChunk");
        };
        read_back_blob.extend_from_slice(&rc.chunk);
        assert_eq!(rc.has_more, ord == 0);
    }
    assert_eq!(read_back_blob, full);

    // Abort of a separate uncommitted TopicBindings version succeeds cleanly.
    let abort_topic_id = Uuid::new_v4();
    let abort_owner = Bytes::copy_from_slice(abort_topic_id.as_bytes());
    let (BrokerResult::BeginVersion(bv2), _) = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                owner_key: abort_owner.clone(),
                kind: StagingKind::TopicBindings,
                base_version: 0,
                expected_records: 1,
                expected_bytes: 16,
                coordinator_token: None,
                operation_id: Some(Uuid::new_v4()),
                is_create: true,
                default_filter: Some("abort/default".into()),
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected BeginVersion");
    };
    client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::AbortVersion(AbortVersionRequest {
                owner_key: abort_owner,
                kind: StagingKind::TopicBindings,
                staged_version: bv2.staged_version,
            }),
            None,
        )
        .await
        .unwrap();

    // 10. Graceful Stop removes peer 2 from ListLive and records immutable death.
    client.stop_peer(reg2.peer).await.unwrap();
    let live_after_stop = client.list_live(None).await.unwrap();
    let live_ids_after_stop: Vec<i32> = live_after_stop
        .peers
        .iter()
        .map(|p| p.peer.broker_id)
        .collect();
    assert_eq!(live_ids_after_stop, vec![1]);
    assert!(
        client
            .death_and_now(reg2.peer)
            .await
            .unwrap()
            .died_at_ms
            .is_some()
    );

    // Confirm placement map revision was NEVER touched by any broker operation!
    let mut placement_rev_after = u64::MAX;
    for node in &nodes {
        if let Ok(v) = node.view().await {
            placement_rev_after = v.catalog.map.revision;
            break;
        }
    }
    if placement_rev_after == u64::MAX
        && let Ok(v) = follower_pm.view().await
    {
        placement_rev_after = v.catalog.map.revision;
    }
    assert_eq!(placement_rev_after, placement_rev_before);

    serve_task.abort();
    follower_pm.stop().await.unwrap();
    for node in nodes {
        node.stop().await.unwrap();
    }

    BrokerRegistryTraceSummary {
        ttl_ms: policy_res.policy.broker_ttl_ms,
        auto_id: reg1.peer.broker_id,
        second_auto_id: reg2.peer.broker_id,
        live_ids_after_two_boots,
        live_ids_after_stop,
        renewal_seq: r1.renewal_seq,
        staged_version,
        read_back_blob,
        placement_rev_before,
        placement_rev_after,
    }
}

/// Restart a lagging voter in a 3-voter Raft cluster and force catch-up over chunked snapshot
/// transfer (>8 MiB containing both placement catalog and broker staged payloads).
pub async fn exercise_raft_lagging_voter_large_snapshot_catchup(
    dir: &std::path::Path,
    mut configs: Vec<partition_manager::PartitionManagerConfig>,
    listeners: Vec<TcpListener>,
) {
    for c in &mut configs {
        c.cluster = "snap-big".into();
        c.raft.raft_snapshot_logs_threshold = 100;
    }
    let mut nodes = Vec::new();
    for (cfg, listener) in configs.iter().cloned().zip(listeners) {
        nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    let leader_idx = leader(&nodes).await;
    let laggard_idx = (leader_idx + 1) % nodes.len();
    let laggard_cfg = {
        let mut c = configs[laggard_idx].clone();
        c.raft_bootstrap = false;
        c
    };

    // Stop the lagging voter so it misses >100 entries and >8 MiB of broker records.
    nodes.remove(laggard_idx).stop().await.unwrap();

    // Serve control RPCs through one of the two remaining voters.
    let serve_pm = Arc::new(nodes.remove(0));
    let ctrl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctrl_addr = ctrl_listener.local_addr().unwrap().to_string();
    let lc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lc_addr = lc_listener.local_addr().unwrap().to_string();
    let serve_task = tokio::spawn(serve_dual(
        ctrl_listener,
        lc_listener,
        Arc::clone(&serve_pm),
    ));

    let client = BrokerMetadataClient::new(Managers {
        cluster: "snap-big".into(),
        endpoints: vec![ctrl_addr],
        lifecycle_endpoints: vec![lc_addr],
    });
    let _ = client.get_policy().await.unwrap();
    let valid_until = client.next_valid_until_ms().await.unwrap();

    let (reg, _) = client
        .register(
            Uuid::new_v4(),
            valid_until,
            Uuid::new_v4(),
            None,
            None,
            555,
            adv("10.0.0.9", 9092, 1883, false),
        )
        .await
        .unwrap();

    // Upload 140 chunks * 64 KiB = ~9 MiB (>8 MiB Raft frame limit!) + >140 log entries
    // so OpenRaft triggers snapshot compaction and log purge.
    let chunk_data = vec![0xA5u8; 64 * 1024];
    let chunk_sha: [u8; 32] = digest::digest(&digest::SHA256, &chunk_data)
        .as_ref()
        .try_into()
        .unwrap();
    let mut full_hasher = digest::Context::new(&digest::SHA256);
    for _ in 0..140 {
        full_hasher.update(&chunk_data);
    }
    let total_sha: [u8; 32] = full_hasher.finish().as_ref().try_into().unwrap();
    let owner_key = Bytes::from_static(b"cg-big-snap");

    let (BrokerResult::BeginVersion(bv), _) = client
        .mutate(
            BrokerCaller::Registered(reg.peer),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                owner_key: owner_key.clone(),
                kind: StagingKind::GroupSnapshot,
                base_version: 0,
                expected_records: 140,
                expected_bytes: (140 * 64 * 1024) as u64,
                coordinator_token: None,
                operation_id: None,
                is_create: false,
                default_filter: None,
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected BeginVersion");
    };
    let staged_version = bv.staged_version;

    let mut renewal_seq = 0u64;
    for ord in 0..140u32 {
        if ord > 0 && ord % 30 == 0 {
            renewal_seq += 1;
            let vu = client.next_valid_until_ms().await.unwrap();
            client
                .renew(Uuid::new_v4(), vu, reg.peer, renewal_seq)
                .await
                .unwrap();
        }
        client
            .mutate(
                BrokerCaller::Registered(reg.peer),
                BrokerMutation::PutPart(PutPartRequest {
                    owner_key: owner_key.clone(),
                    kind: StagingKind::GroupSnapshot,
                    staged_version,
                    ordinal: ord,
                    records_in_part: 1,
                    payload: Bytes::from(chunk_data.clone()),
                    payload_sha256: chunk_sha,
                    filters: Vec::new(),
                }),
                None,
            )
            .await
            .unwrap();
    }
    renewal_seq += 1;
    let vu = client.next_valid_until_ms().await.unwrap();
    client
        .renew(Uuid::new_v4(), vu, reg.peer, renewal_seq)
        .await
        .unwrap();
    client
        .mutate(
            BrokerCaller::Registered(reg.peer),
            BrokerMutation::CommitVersion(CommitVersionRequest {
                owner_key: owner_key.clone(),
                kind: StagingKind::GroupSnapshot,
                staged_version,
                base_version: 0,
                total_sha256: total_sha,
                coordinator_token: None,
                state_version: None,
                group_header: None,
            }),
            None,
        )
        .await
        .unwrap();

    // Wait briefly for snapshot compaction on the 2 active voters, then restart the lagging voter!
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let restarted = PartitionManager::start(laggard_cfg).await.unwrap();

    // Stop the old leader voter so the restarted lagging voter MUST participate in quorum
    // (and serve/elect with the restored >8 MiB snapshot state)!
    tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
    serve_task.abort();
    serve_pm.stop().await.unwrap();

    // Point client directly at the restarted voter!
    let restarted_arc = Arc::new(restarted);
    let r_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let r_addr = r_listener.local_addr().unwrap().to_string();
    let r_lc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let r_lc_addr = r_lc_listener.local_addr().unwrap().to_string();
    let r_serve = tokio::spawn(serve_dual(
        r_listener,
        r_lc_listener,
        Arc::clone(&restarted_arc),
    ));

    let client2 = BrokerMetadataClient::new(Managers {
        cluster: "snap-big".into(),
        endpoints: vec![r_addr],
        lifecycle_endpoints: vec![r_lc_addr],
    });

    // Wait for election & verify broker node + last 64 KiB chunk survived chunked >8 MiB snapshot install!
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match client2.list_live(None).await {
            Ok(live) => {
                assert_eq!(live.peers.len(), 1);
                assert_eq!(live.peers[0].peer, reg.peer);
                break;
            }
            Err(e) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "restarted lagging voter failed to catch up from >8 MiB chunked snapshot: last_err={e:?}"
                );
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    }

    let BrokerResult::ReadBlobChunk(last_chunk) = client2
        .query(
            BrokerQuery::ReadBlobChunk(ReadBlobChunkRequest {
                owner_key,
                kind: StagingKind::GroupSnapshot,
                version: staged_version,
                record_key: Bytes::new(),
                field_tag: 0,
                chunk_ordinal: 139,
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ReadBlobChunk");
    };
    assert_eq!(last_chunk.chunk.as_ref(), chunk_data.as_slice());
    assert!(!last_chunk.has_more);

    r_serve.abort();
    restarted_arc.stop().await.unwrap();
    for n in nodes {
        n.stop().await.unwrap();
    }
    let _ = dir;
}

/// Verifies Phase A1 (M1):
/// 1. `Managers::validate` rejects empty or overlapping general/lifecycle endpoint lists.
/// 2. Each PM listener enforces its [`ListenerScope`] on every frame (rejecting cross-class frames).
/// 3. Saturating all general/bulk accept slots with persistent idle sockets does not stall
///    fresh or pooled lifecycle renewals or PS directory reads through a follower.
pub async fn exercise_lifecycle_listener_isolation_under_general_saturation(
    mut nodes: Vec<PartitionManager>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    assert!(
        Managers::new(
            "sat-c1",
            vec!["127.0.0.1:7900".into()],
            vec!["127.0.0.1:7900".into()]
        )
        .is_err(),
        "overlapping general and lifecycle endpoints must be rejected"
    );
    assert!(
        Managers::new("sat-c1", vec![], vec!["127.0.0.1:7901".into()]).is_err(),
        "empty general endpoints must be rejected"
    );

    let leader_idx = leader(&nodes).await;
    let follower_idx = (leader_idx + 1) % nodes.len();
    let follower_pm = Arc::new(nodes.remove(follower_idx));

    let general_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let general_addr = general_listener.local_addr().unwrap().to_string();
    let lifecycle_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lifecycle_addr = lifecycle_listener.local_addr().unwrap().to_string();

    // Small general accept cap (4) so we can deterministically saturate every slot.
    let gen_task = tokio::spawn(serve_scoped(
        general_listener,
        Arc::clone(&follower_pm),
        ListenerScope::General,
        4,
    ));
    let lc_task = tokio::spawn(serve_scoped(
        lifecycle_listener,
        Arc::clone(&follower_pm),
        ListenerScope::Lifecycle,
        32,
    ));

    // Helper: send one raw PmRequest frame directly to a chosen socket address.
    async fn send_raw(
        addr: &str,
        req: partition_api::control::PmRequest,
    ) -> partition_api::control::PmReply {
        let mut s = TcpStream::connect(addr).await.unwrap();
        let bytes = partition_api::fb_codec::pm::encode_control_request(
            &partition_api::control::PmControlRequest {
                deadline_ms: Some(partition_api::rpc::now_ms().unwrap() + 5_000),
                request: req,
            },
        );
        s.write_u32(bytes.len() as u32).await.unwrap();
        s.write_all(&bytes).await.unwrap();
        let len = s.read_u32().await.unwrap() as usize;
        let mut reply_buf = vec![0u8; len];
        s.read_exact(&mut reply_buf).await.unwrap();
        partition_api::fb_codec::pm::decode_control_reply(&reply_buf).unwrap()
    }

    // Cross-class frames must be rejected on both listeners.
    let wrong_on_general = send_raw(
        &general_addr,
        partition_api::control::PmRequest::Broker {
            cluster: "sat-c1".into(),
            call: BrokerCall::Query(BrokerQuery::GetBrokerPolicy),
        },
    )
    .await;
    assert!(
        matches!(
            wrong_on_general,
            partition_api::control::PmReply::Broker(BrokerReply::Rejected(
                BrokerError::Invalid { .. }
            ))
        ),
        "general listener must reject Lifecycle frames, got {wrong_on_general:?}"
    );

    let wrong_on_lifecycle = send_raw(
        &lifecycle_addr,
        partition_api::control::PmRequest::Broker {
            cluster: "sat-c1".into(),
            call: BrokerCall::Query(BrokerQuery::ListTopics { cursor: None }),
        },
    )
    .await;
    assert!(
        matches!(
            wrong_on_lifecycle,
            partition_api::control::PmReply::Broker(BrokerReply::Rejected(
                BrokerError::Invalid { .. }
            ))
        ),
        "lifecycle listener must reject Bulk/Ordinary frames, got {wrong_on_lifecycle:?}"
    );

    // Saturate ALL 4 general accept slots with persistent idle sockets.
    let mut idle_hogs = Vec::new();
    for _ in 0..8 {
        idle_hogs.push(TcpStream::connect(&general_addr).await.unwrap());
    }
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Both pooled client lifecycle calls and brand-new lifecycle connections through the follower
    // must complete well within the 2s renewal budget while general ingress is saturated.
    let managers =
        Managers::new("sat-c1", vec![general_addr], vec![lifecycle_addr.clone()]).unwrap();
    let client = BrokerMetadataClient::new(managers.clone());
    let _policy = client.get_policy().await.unwrap();
    let vu = client.next_valid_until_ms().await.unwrap();
    let (reg, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            None,
            None,
            10,
            adv("10.0.0.10", 9092, 0, false),
        )
        .await
        .unwrap();
    let (renewed, _) = client.renew(Uuid::new_v4(), vu, reg.peer, 1).await.unwrap();
    assert_eq!(renewed.renewal_seq, 1);
    let _dir = managers.directory().await.unwrap();

    // Fresh non-pooled TCP connection to lifecycle listener also succeeds immediately.
    let fresh_reply = send_raw(
        &lifecycle_addr,
        partition_api::control::PmRequest::Broker {
            cluster: "sat-c1".into(),
            call: BrokerCall::Query(BrokerQuery::GetBrokerPolicy),
        },
    )
    .await;
    assert!(matches!(
        fresh_reply,
        partition_api::control::PmReply::Broker(BrokerReply::Ok { .. })
    ));

    drop(idle_hogs);
    gen_task.abort();
    lc_task.abort();
    follower_pm.stop().await.unwrap();
    for n in nodes {
        n.stop().await.unwrap();
    }
}

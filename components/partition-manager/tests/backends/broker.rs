//! Backend parity tests for PM broker metadata (MySQL vs 3-voter OpenRaft + RocksDB),
//! exercised directly and forwarded through followers before any Partition Server exists.

use std::sync::Arc;

use aws_lc_rs::digest;
use partition_api::broker::{
    AbortVersionRequest, BeginVersionRequest, BootStatus, BrokerAdvertisement, BrokerCall,
    BrokerCaller, BrokerError, BrokerMutation, BrokerQuery, BrokerReply, BrokerResult,
    CommitVersionRequest, PutPartRequest, RegistrationStatus, TopicExtentPolicy, TopicSpec,
    encode_binding_part_canonical, sha256_binding_filters,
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

    // 9. Bounded typed binding staging: BeginVersion -> PutPart (incl. duplicate & gap rejection) -> CommitVersion -> AbortVersion.
    let part0 = vec!["stage/part0/a".to_string(), "stage/part0/b".to_string()];
    let part1 = vec!["stage/part1/c".to_string()];
    let expected_bytes: u64 = part0.iter().chain(&part1).map(|s| s.len() as u64).sum();
    let sha0 = sha256_binding_filters(&part0);
    let sha1 = sha256_binding_filters(&part1);
    let mut rolling = digest::Context::new(&digest::SHA256);
    rolling.update(&encode_binding_part_canonical(&part0));
    rolling.update(&encode_binding_part_canonical(&part1));
    let total_sha: [u8; 32] = rolling.finish().as_ref().try_into().unwrap();
    let staged_topic_id = Uuid::new_v4();

    let (BrokerResult::BeginVersion(bv), _) = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                topic_id: staged_topic_id,
                base_version: 0,
                expected_records: 3,
                expected_bytes,
                operation_id: Uuid::new_v4(),
                is_create: true,
                default_filter: "stage/default".into(),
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
                topic_id: staged_topic_id,
                staged_version,
                ordinal: 1,
                records_in_part: 1,
                payload_sha256: sha1,
                filters: part1.clone(),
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
                    topic_id: staged_topic_id,
                    staged_version,
                    ordinal: 0,
                    records_in_part: 2,
                    payload_sha256: sha0,
                    filters: part0.clone(),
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
                topic_id: staged_topic_id,
                staged_version,
                ordinal: 1,
                records_in_part: 1,
                payload_sha256: sha1,
                filters: part1,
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
                topic_id: staged_topic_id,
                staged_version,
                base_version: 0,
                total_sha256: total_sha,
            }),
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected CommitVersion");
    };
    assert_eq!(cv.committed_version, staged_version);

    // Abort of a separate uncommitted binding generation succeeds cleanly.
    let abort_topic_id = Uuid::new_v4();
    let (BrokerResult::BeginVersion(bv2), _) = client
        .mutate(
            BrokerCaller::Registered(reg1_new.peer),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                topic_id: abort_topic_id,
                base_version: 0,
                expected_records: 1,
                expected_bytes: 16,
                operation_id: Uuid::new_v4(),
                is_create: true,
                default_filter: "abort/default".into(),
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
                topic_id: abort_topic_id,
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

    // Upload 120 binding parts * 100 filters * ~420 B each (~5 MiB binding rows + ~5 MiB staged
    // parts = >10 MiB > 8 MiB Raft frame limit!) + >120 log entries so OpenRaft triggers snapshot
    // compaction and log purge.
    const PARTS: u32 = 120;
    const FILTERS_PER_PART: usize = 100;
    let pad = "x".repeat(400);
    let mut part_filters: Vec<Vec<String>> = Vec::with_capacity(PARTS as usize);
    let mut expected_bytes = 0u64;
    let mut full_hasher = digest::Context::new(&digest::SHA256);
    for ord in 0..PARTS {
        let mut filters = Vec::with_capacity(FILTERS_PER_PART);
        for idx in 0..FILTERS_PER_PART {
            let f = format!("snap/p{ord:03}/f{idx:03}/{pad}");
            expected_bytes += f.len() as u64;
            filters.push(f);
        }
        full_hasher.update(&encode_binding_part_canonical(&filters));
        part_filters.push(filters);
    }
    let total_sha: [u8; 32] = full_hasher.finish().as_ref().try_into().unwrap();
    let topic_id = Uuid::new_v4();
    let topic_op = Uuid::new_v4();
    let default_filter = "snap/big/default".to_string();

    let (BrokerResult::BeginVersion(bv), _) = client
        .mutate(
            BrokerCaller::Registered(reg.peer),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                topic_id,
                base_version: 0,
                expected_records: PARTS * FILTERS_PER_PART as u32,
                expected_bytes,
                operation_id: topic_op,
                is_create: true,
                default_filter: default_filter.clone(),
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
    for (ord, filters) in part_filters.iter().enumerate() {
        if ord > 0 && ord % 30 == 0 {
            renewal_seq += 1;
            let vu = client.next_valid_until_ms().await.unwrap();
            client
                .renew(Uuid::new_v4(), vu, reg.peer, renewal_seq)
                .await
                .unwrap();
        }
        let part_sha = sha256_binding_filters(filters);
        client
            .mutate(
                BrokerCaller::Registered(reg.peer),
                BrokerMutation::PutPart(PutPartRequest {
                    topic_id,
                    staged_version,
                    ordinal: ord as u32,
                    records_in_part: filters.len() as u32,
                    payload_sha256: part_sha,
                    filters: filters.clone(),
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
                topic_id,
                staged_version,
                base_version: 0,
                total_sha256: total_sha,
            }),
            None,
        )
        .await
        .unwrap();
    let topic_spec = TopicSpec {
        name: "snap.big.topic".into(),
        num_partitions: 1,
        replication_factor: 1,
        storage_class: 0,
        timestamp_type: 0,
        retention_ms: 86_400_000,
        max_message_bytes: 1_048_588,
        mqtt_partition_strategy: 0,
        default_filter: default_filter.clone(),
        initial_custom_filters: Vec::new(),
        staged_bindings_gen: Some(staged_version),
        extent_policy: TopicExtentPolicy {
            min_capacity: 262_144,
            max_capacity: 16_777_216,
            cache: true,
            scale_factor: 2,
            enable_extent_pool: false,
        },
    };
    client
        .mutate(
            BrokerCaller::Registered(reg.peer),
            BrokerMutation::BeginTopic {
                op_id: topic_op,
                topic_id,
                spec: topic_spec,
            },
            None,
        )
        .await
        .unwrap();
    client
        .mutate(
            BrokerCaller::Registered(reg.peer),
            BrokerMutation::RecordPartition {
                op_id: topic_op,
                topic_id,
                partition_idx: 0,
                stream_id: 7777,
            },
            None,
        )
        .await
        .unwrap();
    client
        .mutate(
            BrokerCaller::Registered(reg.peer),
            BrokerMutation::PublishTopic {
                op_id: topic_op,
                topic_id,
                bindings_gen: staged_version,
            },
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

    // Wait for election & verify broker node + all 12,001 bindings survived >8 MiB snapshot install!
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

    let mut total_bindings = 0usize;
    let mut saw_last = false;
    let last_expected = part_filters.last().and_then(|p| p.last()).unwrap().as_str();
    let mut cursor = None;
    loop {
        let BrokerResult::Bindings(page) = client2
            .query(
                BrokerQuery::ListBindings {
                    topic_id: Some(topic_id),
                    cursor,
                },
                None,
            )
            .await
            .unwrap()
        else {
            panic!("expected Bindings");
        };
        total_bindings += page.bindings.len();
        if page
            .bindings
            .iter()
            .any(|b| b.topic_filter == last_expected)
        {
            saw_last = true;
        }
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(total_bindings, PARTS as usize * FILTERS_PER_PART + 1);
    assert!(
        saw_last,
        "last staged binding must survive chunked snapshot"
    );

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

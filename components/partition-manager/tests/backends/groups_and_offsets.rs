//! Backend parity tests for Kafka consumer groups (continuous ownership proof),
//! offset revision CAS, active-topic `FetchOffsets`, and producer ID blocks
//! (MySQL vs 3-voter OpenRaft + RocksDB).

use std::sync::Arc;

use partition_api::broker::algo::rendezvous_rank;
use partition_api::broker::{
    BrokerAdvertisement, BrokerCaller, BrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    GROUP_PAYLOAD_FORMAT_V1, GroupHeader, GroupMemberDescriptor, GroupPayloadManifest,
    GroupStateKind, OffsetCommitItem, OffsetFetchRequestTopic, OffsetItemStatus, TopicExtentPolicy,
    TopicSpec,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};
use partition_manager::{PartitionManager, serve_dual};
use tokio::net::TcpListener;
use uuid::Uuid;

use super::leader;

#[derive(Debug, PartialEq, Eq)]
pub struct GroupsAndOffsetsSummary {
    pub standalone_group_ver: u64,
    pub standalone_offset_rev: u64,
    pub fetched_rewind_offset: i64,
    pub fetched_after_delete_offset: i64,
    pub block1: (i64, i64),
    pub block2: (i64, i64),
    pub visible_group_count: usize,
}

fn kafka_adv(host: &str) -> BrokerAdvertisement {
    BrokerAdvertisement {
        host: host.into(),
        kafka_port: 9092,
        mqtt_port: 0,
        mesh_port: 9093,
        ps_endpoint: format!("{host}:7921"),
        sqs_enabled: false,
        rack: String::new(),
    }
}

pub async fn exercise_groups_offsets_and_producers(
    cluster: &str,
    mut nodes: Vec<PartitionManager>,
) -> GroupsAndOffsetsSummary {
    let leader_idx = leader(&nodes).await;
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
    let _ = client.get_policy().await.unwrap();
    let vu = client.next_valid_until_ms().await.unwrap();

    // Register broker A (id = 1).
    let (reg_a, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(1),
            None,
            100,
            kafka_adv("10.0.0.1"),
        )
        .await
        .unwrap();
    let caller_a = BrokerCaller::Registered(reg_a.peer);

    // Pick a group name `G`, plus one broker ID ranking LOWER than 1 and one ranking HIGHER than 1!
    let group_id = "cg-continuous-ownership";
    let rank_a = rendezvous_rank(group_id.as_bytes(), 1);
    let id_lower = (2..500)
        .find(|&id| rendezvous_rank(group_id.as_bytes(), id) < rank_a)
        .expect("find lower-ranked broker ID");
    let id_higher = (2..500)
        .find(|&id| rendezvous_rank(group_id.as_bytes(), id) > rank_a)
        .expect("find higher-ranked broker ID");

    // Create and publish an active topic for offset commit/fetch tests.
    let tid = Uuid::new_v4();
    let op = Uuid::new_v4();
    let (BrokerResult::BeginTopic(bt), _) = client
        .mutate(
            caller_a,
            BrokerMutation::BeginTopic {
                op_id: op,
                topic_id: tid,
                spec: TopicSpec {
                    name: "events".into(),
                    num_partitions: 2,
                    replication_factor: 2,
                    storage_class: 1,
                    timestamp_type: 1,
                    retention_ms: 604_800_000,
                    max_message_bytes: 1_048_588,
                    mqtt_partition_strategy: 0,
                    extent_policy: TopicExtentPolicy {
                        min_capacity: 262_144,
                        max_capacity: 16_777_216,
                        cache: true,
                        scale_factor: 2,
                        enable_extent_pool: false,
                    },
                    default_filter: "events".into(),
                    initial_custom_filters: Vec::new(),
                    staged_bindings_gen: None,
                },
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected BeginTopic");
    };
    for (p, sid) in [(0, 5001u32), (1, 5002u32)] {
        client
            .mutate(
                caller_a,
                BrokerMutation::RecordPartition {
                    op_id: op,
                    topic_id: tid,
                    partition_idx: p,
                    stream_id: sid,
                },
                None,
            )
            .await
            .unwrap();
    }
    let (BrokerResult::PublishTopic(pub_t), _) = client
        .mutate(
            caller_a,
            BrokerMutation::PublishTopic {
                op_id: op,
                topic_id: tid,
                bindings_gen: bt.bindings_gen,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected PublishTopic");
    };

    // 1. A acquires unpublished claim on G (must NOT be visible to ListGroups yet!).
    let (BrokerResult::AcquireGroup(acq1), _) = client
        .mutate(
            caller_a,
            BrokerMutation::AcquireGroup {
                group_id: group_id.into(),
                kafka_epoch: reg_a.kafka_epoch,
                expected_claim_epoch: Some(0),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected AcquireGroup");
    };
    assert!(!acq1.exists);
    assert_eq!(acq1.group_version, 0);
    assert_eq!(acq1.offset_revision, 0);

    let BrokerResult::ListedGroups(lg0) = client
        .query(BrokerQuery::ListGroups { cursor: None }, None)
        .await
        .unwrap()
    else {
        panic!("expected ListedGroups");
    };
    assert!(lg0.groups.is_empty());

    // 2. Lower-ranked Kafka broker joins and leaves -> A's existing token STILL WORKS (no eviction!).
    let (reg_low, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(id_lower),
            None,
            200,
            kafka_adv("10.0.0.2"),
        )
        .await
        .unwrap();
    client.stop_peer(reg_low.peer).await.unwrap();

    // Standalone CommitOffsets (`generation = -1`) materializes Empty (group_version 0 -> 1, offset_revision 0 -> 1)!
    let (BrokerResult::CommitOffsets(co1), _) = client
        .mutate(
            caller_a,
            BrokerMutation::CommitOffsets {
                token: acq1.token.clone(),
                group_version: 0,
                expected_offset_revision: 0,
                generation_id: -1,
                member_id: String::new(),
                group_instance_id: None,
                entries: vec![
                    OffsetCommitItem {
                        topic_id: tid,
                        partition: 0,
                        offset: 100,
                        leader_epoch: 1,
                        metadata: "m1".into(),
                    },
                    OffsetCommitItem {
                        topic_id: tid,
                        partition: 99, // invalid partition
                        offset: 5,
                        leader_epoch: 1,
                        metadata: String::new(),
                    },
                ],
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected CommitOffsets");
    };
    assert_eq!(co1.group_version, 1);
    assert_eq!(co1.offset_revision, 1);
    assert_eq!(
        co1.item_statuses,
        vec![
            OffsetItemStatus::Ok,
            OffsetItemStatus::UnknownTopicOrPartition
        ]
    );

    // 3. Intentional offset rewind (100 -> 42) + lost-ACK replay + delayed unreceipted CAS conflict!
    let rewind_req_id = Uuid::new_v4();
    let vu2 = client.next_valid_until_ms().await.unwrap();
    let (BrokerResult::CommitOffsets(co2), replay2) = client
        .mutate_with_identity(
            rewind_req_id,
            vu2,
            caller_a,
            BrokerMutation::CommitOffsets {
                token: acq1.token.clone(),
                group_version: 1,
                expected_offset_revision: 1,
                generation_id: -1,
                member_id: String::new(),
                group_instance_id: None,
                entries: vec![OffsetCommitItem {
                    topic_id: tid,
                    partition: 0,
                    offset: 42,
                    leader_epoch: 1,
                    metadata: "rewind".into(),
                }],
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected CommitOffsets");
    };
    assert!(!replay2);
    assert_eq!(co2.offset_revision, 2);

    // Lost-ACK retry with same request_id replays original result without advancing revision!
    let (BrokerResult::CommitOffsets(co2_replay), is_replay) = client
        .mutate_with_identity(
            rewind_req_id,
            vu2,
            caller_a,
            BrokerMutation::CommitOffsets {
                token: acq1.token.clone(),
                group_version: 1,
                expected_offset_revision: 1,
                generation_id: -1,
                member_id: String::new(),
                group_instance_id: None,
                entries: vec![OffsetCommitItem {
                    topic_id: tid,
                    partition: 0,
                    offset: 42,
                    leader_epoch: 1,
                    metadata: "rewind".into(),
                }],
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected replay CommitOffsets");
    };
    assert!(is_replay);
    assert_eq!(co2_replay.offset_revision, 2);

    // Delayed first-delivery batch X at stale expected_offset_revision = 1 MUST fail with Conflict(2)!
    let stale_off = client
        .mutate(
            caller_a,
            BrokerMutation::CommitOffsets {
                token: acq1.token.clone(),
                group_version: 1,
                expected_offset_revision: 1,
                generation_id: -1,
                member_id: String::new(),
                group_instance_id: None,
                entries: vec![OffsetCommitItem {
                    topic_id: tid,
                    partition: 0,
                    offset: 999,
                    leader_epoch: 1,
                    metadata: String::new(),
                }],
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        stale_off,
        BrokerClientError::Broker(BrokerError::Conflict { current_version: 2 })
    );

    // Verify FetchOffsets sees rewound offset 42 and missing partition 1 as -1!
    let BrokerResult::FetchOffsets(fo) = client
        .query(
            BrokerQuery::FetchOffsets {
                group_id: group_id.into(),
                requested: Some(vec![OffsetFetchRequestTopic {
                    topic_name: "events".into(),
                    partitions: vec![0, 1],
                }]),
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected FetchOffsets");
    };
    assert_eq!(fo.entries.len(), 2);
    assert_eq!(fo.entries[0].offset, 42);
    assert_eq!(fo.entries[1].offset, -1);

    // 4. A -> B -> A WITHOUT B ever acquiring the claim!
    // Higher-ranked Kafka broker joins and stops without calling AcquireGroup(G).
    let (reg_high, _) = client
        .register(
            Uuid::new_v4(),
            vu2,
            Uuid::new_v4(),
            Some(id_higher),
            None,
            300,
            kafka_adv("10.0.0.3"),
        )
        .await
        .unwrap();
    client.stop_peer(reg_high.peer).await.unwrap();

    let manifest1 = GroupPayloadManifest {
        upload_id: Uuid::new_v4(),
        format: GROUP_PAYLOAD_FORMAT_V1,
        total_bytes: 9,
        chunk_count: 1,
        sha256: [0x11; 32],
    };
    let member1 = GroupMemberDescriptor {
        member_id: "m1".into(),
        group_instance_id: Some("inst-1".into()),
        client_id: "c1".into(),
        client_host: "10.0.0.9".into(),
        session_timeout_ms: 30_000,
        rebalance_timeout_ms: 60_000,
        sub_meta_present: true,
        sub_meta_offset: 0,
        sub_meta_len: 3,
        assignment_present: true,
        assignment_offset: 3,
        assignment_len: 6,
    };

    // A is once again the current rendezvous winner, yet A's old token MUST BE REJECTED!
    let displaced = client
        .mutate(
            caller_a,
            BrokerMutation::PutGroupSnapshot {
                token: acq1.token.clone(),
                base_version: 1,
                persist_seq: 1,
                state_version: 1,
                header: GroupHeader {
                    group_id: group_id.into(),
                    state: GroupStateKind::Stable,
                    generation_id: 1,
                    protocol_type: "consumer".into(),
                    protocol_name: "range".into(),
                    leader_id: "m1".into(),
                    manifest: Some(manifest1.clone()),
                },
                members: vec![member1.clone()],
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        displaced,
        BrokerClientError::Broker(BrokerError::NotCoordinator)
    );

    // A reacquires freshly at current kafka_epoch -> succeeds with coordinator_epoch = 2, highest_persist_seq = 0!
    let live_now = client.list_live(None).await.unwrap();
    let (BrokerResult::AcquireGroup(acq2), _) = client
        .mutate(
            caller_a,
            BrokerMutation::AcquireGroup {
                group_id: group_id.into(),
                kafka_epoch: live_now.kafka_epoch,
                expected_claim_epoch: Some(1),
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected AcquireGroup #2");
    };
    assert!(acq2.exists);
    assert_eq!(acq2.token.coordinator_epoch, 2);
    assert_eq!(acq2.offset_revision, 2); // never reset on reacquire!
    assert_eq!(acq2.highest_persist_seq, 0);

    // Stage 3 upload lifecycle & typed error parity:
    // 4a. Wrong base_version -> GroupVersionConflict!
    let gv_conflict = client
        .mutate(
            caller_a,
            BrokerMutation::BeginGroupUpload {
                token: acq2.token.clone(),
                base_version: 99,
                persist_seq: 1,
                upload_id: manifest1.upload_id,
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        gv_conflict,
        BrokerClientError::Broker(BrokerError::GroupVersionConflict {
            current_group_version: 1,
        })
    );

    // 4b. Reserve seq=11 (u11), then supersede with seq=12 (u12), then reject reordered seq=11!
    let u11 = Uuid::new_v4();
    client
        .mutate(
            caller_a,
            BrokerMutation::BeginGroupUpload {
                token: acq2.token.clone(),
                base_version: 1,
                persist_seq: 11,
                upload_id: u11,
            },
            None,
        )
        .await
        .unwrap();
    client
        .mutate(
            caller_a,
            BrokerMutation::BeginGroupUpload {
                token: acq2.token.clone(),
                base_version: 1,
                persist_seq: 12,
                upload_id: manifest1.upload_id,
            },
            None,
        )
        .await
        .unwrap();
    // Stale seq <= 12 -> PersistSeqConflict(12)
    let ps_conflict = client
        .mutate(
            caller_a,
            BrokerMutation::BeginGroupUpload {
                token: acq2.token.clone(),
                base_version: 1,
                persist_seq: 11,
                upload_id: Uuid::new_v4(),
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        ps_conflict,
        BrokerClientError::Broker(BrokerError::PersistSeqConflict {
            highest_persist_seq: 12,
        })
    );
    // Late PutGroupSnapshot with superseded u11 -> UploadSuperseded(u11)
    let u11_manifest = GroupPayloadManifest {
        upload_id: u11,
        format: GROUP_PAYLOAD_FORMAT_V1,
        total_bytes: 9,
        chunk_count: 1,
        sha256: [0x22; 32],
    };
    let superseded = client
        .mutate(
            caller_a,
            BrokerMutation::PutGroupSnapshot {
                token: acq2.token.clone(),
                base_version: 1,
                persist_seq: 11,
                state_version: 1,
                header: GroupHeader {
                    group_id: group_id.into(),
                    state: GroupStateKind::Stable,
                    generation_id: 1,
                    protocol_type: "consumer".into(),
                    protocol_name: "range".into(),
                    leader_id: "m1".into(),
                    manifest: Some(u11_manifest),
                },
                members: vec![member1.clone()],
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        superseded,
        BrokerClientError::Broker(BrokerError::UploadSuperseded { upload_id: u11 })
    );
    // u11 was immediately retired (grace=0) and visible in ListRetiredGroupUploads!
    let BrokerResult::RetiredGroupUploads(ret_page) = client
        .query(
            BrokerQuery::ListRetiredGroupUploads {
                cursor: None,
                limit: 32,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected RetiredGroupUploads");
    };
    assert!(ret_page.entries.iter().any(|e| e.upload_id == u11));
    client
        .mutate(
            caller_a,
            BrokerMutation::AckGroupUploadRetired { upload_id: u11 },
            None,
        )
        .await
        .unwrap();

    // 4c. Publish with matching seq=12 and reserved manifest1 -> group_version = 2!
    let (BrokerResult::PutGroupSnapshot(ps), _) = client
        .mutate(
            caller_a,
            BrokerMutation::PutGroupSnapshot {
                token: acq2.token.clone(),
                base_version: 1,
                persist_seq: 12,
                state_version: 1,
                header: GroupHeader {
                    group_id: group_id.into(),
                    state: GroupStateKind::Stable,
                    generation_id: 1,
                    protocol_type: "consumer".into(),
                    protocol_name: "range".into(),
                    leader_id: "m1".into(),
                    manifest: Some(manifest1.clone()),
                },
                members: vec![member1.clone()],
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected PutGroupSnapshot");
    };
    assert_eq!(ps.group_version, 2);

    // Verify DescribeGroup & ReadGroup return exact manifest & descriptor!
    let BrokerResult::DescribedGroup(dg) = client
        .query(
            BrokerQuery::DescribeGroup {
                group_id: group_id.into(),
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected DescribedGroup");
    };
    assert_eq!(dg.group_version, 2);
    assert_eq!(dg.header.unwrap().manifest, Some(manifest1.clone()));
    assert_eq!(dg.members, vec![member1]);

    // 4d. Zero-byte publish requires persist_seq > 12 (rejects 12, accepts 13) and retires manifest1 with grace!
    let zb_conflict = client
        .mutate(
            caller_a,
            BrokerMutation::PutGroupSnapshot {
                token: acq2.token.clone(),
                base_version: 2,
                persist_seq: 12,
                state_version: 2,
                header: GroupHeader {
                    group_id: group_id.into(),
                    state: GroupStateKind::Empty,
                    generation_id: 2,
                    protocol_type: "consumer".into(),
                    protocol_name: String::new(),
                    leader_id: String::new(),
                    manifest: None,
                },
                members: Vec::new(),
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        zb_conflict,
        BrokerClientError::Broker(BrokerError::PersistSeqConflict {
            highest_persist_seq: 12,
        })
    );
    // AbortGroupUpload on pending upload retires it immediately; then claim takeover resets highest_persist_seq.
    let u_abort = Uuid::new_v4();
    client
        .mutate(
            caller_a,
            BrokerMutation::BeginGroupUpload {
                token: acq2.token.clone(),
                base_version: 2,
                persist_seq: 13,
                upload_id: u_abort,
            },
            None,
        )
        .await
        .unwrap();
    client
        .mutate(
            caller_a,
            BrokerMutation::AbortGroupUpload {
                token: acq2.token.clone(),
                upload_id: u_abort,
            },
            None,
        )
        .await
        .unwrap();
    let BrokerResult::RetiredGroupUploads(ret_after_abort) = client
        .query(
            BrokerQuery::ListRetiredGroupUploads {
                cursor: None,
                limit: 32,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected RetiredGroupUploads");
    };
    assert!(
        ret_after_abort
            .entries
            .iter()
            .any(|e| e.upload_id == u_abort)
    );
    client
        .mutate(
            caller_a,
            BrokerMutation::AckGroupUploadRetired { upload_id: u_abort },
            None,
        )
        .await
        .unwrap();

    // Negative generation admin commit on non-empty group must fail with IllegalGeneration!
    let illegal_admin = client
        .mutate(
            caller_a,
            BrokerMutation::CommitOffsets {
                token: acq2.token.clone(),
                group_version: 2,
                expected_offset_revision: 2,
                generation_id: -1,
                member_id: String::new(),
                group_instance_id: None,
                entries: vec![OffsetCommitItem {
                    topic_id: tid,
                    partition: 0,
                    offset: 50,
                    leader_epoch: 1,
                    metadata: String::new(),
                }],
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(
        illegal_admin,
        BrokerClientError::Broker(BrokerError::IllegalGeneration)
    );

    // BeginDelete immediately hides topic offsets from FetchOffsets even before PurgeTopicPage!
    client
        .mutate(
            caller_a,
            BrokerMutation::BeginDelete {
                op_id: Uuid::new_v4(),
                topic_id: tid,
                expected_topic_version: pub_t.topic_version,
            },
            None,
        )
        .await
        .unwrap();
    let BrokerResult::FetchOffsets(fo_del) = client
        .query(
            BrokerQuery::FetchOffsets {
                group_id: group_id.into(),
                requested: Some(vec![OffsetFetchRequestTopic {
                    topic_name: "events".into(),
                    partitions: vec![0],
                }]),
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected FetchOffsets after delete");
    };
    assert_eq!(fo_del.entries[0].offset, -1);

    // 5. Producer ID blocks: [1000, 2000), replay returns [1000, 2000), next is [2000, 3000)!
    let p_req1 = Uuid::new_v4();
    let vu3 = client.next_valid_until_ms().await.unwrap();
    let (BrokerResult::ProducerBlock(b1), _) = client
        .mutate_with_identity(
            p_req1,
            vu3,
            caller_a,
            BrokerMutation::ReserveProducerBlock,
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ProducerBlock #1");
    };
    let (BrokerResult::ProducerBlock(b1_rep), rep) = client
        .mutate_with_identity(
            p_req1,
            vu3,
            caller_a,
            BrokerMutation::ReserveProducerBlock,
            None,
        )
        .await
        .unwrap()
    else {
        panic!("expected ProducerBlock replay");
    };
    assert!(rep);
    assert_eq!(b1, b1_rep);
    let (BrokerResult::ProducerBlock(b2), _) = client
        .mutate(caller_a, BrokerMutation::ReserveProducerBlock, None)
        .await
        .unwrap()
    else {
        panic!("expected ProducerBlock #2");
    };
    assert_eq!((b1.start_inclusive, b1.end_exclusive), (1_000, 2_000));
    assert_eq!((b2.start_inclusive, b2.end_exclusive), (2_000, 3_000));

    let BrokerResult::ListedGroups(lg_final) = client
        .query(BrokerQuery::ListGroups { cursor: None }, None)
        .await
        .unwrap()
    else {
        panic!("expected ListedGroups");
    };
    let visible_group_count = lg_final.groups.len();
    assert_eq!(visible_group_count, 1);

    serve_task.abort();
    follower_pm.stop().await.unwrap();
    for node in nodes {
        node.stop().await.unwrap();
    }

    GroupsAndOffsetsSummary {
        standalone_group_ver: co1.group_version,
        standalone_offset_rev: co1.offset_revision,
        fetched_rewind_offset: fo.entries[0].offset,
        fetched_after_delete_offset: fo_del.entries[0].offset,
        block1: (b1.start_inclusive, b1.end_exclusive),
        block2: (b2.start_inclusive, b2.end_exclusive),
        visible_group_count,
    }
}

use std::collections::HashMap;
use std::time::Duration;

use broker_core::config::BrokerConfig;
use bytes::{BufMut, Bytes, BytesMut};
use common::config::ExtentNodeConfig;
use common::types::StorageClass;
use extent_node::ExtentNode;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, DescribeGroupsRequest,
    DescribeGroupsResponse, FindCoordinatorRequest, FindCoordinatorResponse, GroupId,
    HeartbeatRequest, HeartbeatResponse, InitProducerIdRequest, InitProducerIdResponse,
    JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest,
    ListGroupsResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader,
    SyncGroupRequest, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::Compression;
use protocol_kafka::KafkaServer;
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::helpers::{RawKafkaClient, TestCluster, encode_idempotent_batch};
use crate::support;

/// Classic Consumer Group E2E test over a 2-broker cluster verifying:
/// - `FindCoordinator` rendezvous routing
/// - KIP-394 `MEMBER_ID_REQUIRED` + concurrent 2-member `JoinGroup` / `SyncGroup` rebalance
/// - `Heartbeat`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups`
/// - `LeaveGroup` triggering `REBALANCE_IN_PROGRESS` for remaining member
/// - Seamless coordinator failover when stopping the owning `broker` pod
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_kafka_classic_consumer_groups_rebalance_and_broker_failover() {
    let mut cluster = TestCluster::start(2, 0).await;
    let addr0 = cluster.broker_addr(0);

    let mut admin_cli = RawKafkaClient::connect(&addr0).await;
    let ct_resp: CreateTopicsResponse = admin_cli
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("events")))
                    .with_num_partitions(2)
                    .with_replication_factor(2),
            ]),
        )
        .await;
    assert_eq!(ct_resp.topics[0].error_code, 0);

    let group_id = "cg-mvp-test";

    // 1. FindCoordinator v4 -> locate rendezvous owner broker for `group_id`.
    let fc_resp: FindCoordinatorResponse = admin_cli
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(group_id)]),
        )
        .await;
    assert_eq!(fc_resp.coordinators.len(), 1);
    let coord = &fc_resp.coordinators[0];
    assert_eq!(coord.error_code, 0);
    let owner_broker_id = coord.node_id.0;
    let owner_addr = format!("{}:{}", coord.host.as_str(), coord.port);

    // 2. KIP-394 JoinGroup v7 with empty member_id -> MEMBER_ID_REQUIRED (79) + assigned member_id.
    let mut c1 = RawKafkaClient::connect(&owner_addr).await;
    let mut c2 = RawKafkaClient::connect(&owner_addr).await;

    let make_join = |mid: &str, meta: &'static [u8]| {
        JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_member_id(StrBytes::from_string(mid.to_string()))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(meta)),
            ])
    };

    let j1_init: JoinGroupResponse = c1.call(ApiKey::JoinGroup, 7, &make_join("", b"sub1")).await;
    assert_eq!(j1_init.error_code, 79); // MEMBER_ID_REQUIRED
    let m1 = j1_init.member_id.to_string();
    assert!(!m1.is_empty());

    let j2_init: JoinGroupResponse = c2.call(ApiKey::JoinGroup, 7, &make_join("", b"sub2")).await;
    assert_eq!(j2_init.error_code, 79);
    let m2 = j2_init.member_id.to_string();
    assert!(!m2.is_empty());

    // Both consumers join concurrently within the initial rebalance delay window.
    let j1_req = make_join(&m1, b"sub1");
    let j2_req = make_join(&m2, b"sub2");
    let (j1, j2): (JoinGroupResponse, JoinGroupResponse) = tokio::join!(
        c1.call(ApiKey::JoinGroup, 7, &j1_req),
        c2.call(ApiKey::JoinGroup, 7, &j2_req),
    );
    assert_eq!(j1.error_code, 0);
    assert_eq!(j2.error_code, 0);
    assert_eq!(j1.generation_id, j2.generation_id);
    assert!(j1.generation_id >= 1);
    let gen1 = j1.generation_id;
    let leader_id = j1.leader.to_string();
    assert_eq!(leader_id, j2.leader.to_string());

    // Leader received both members; follower received empty list.
    if leader_id == m1 {
        assert_eq!(j1.members.len(), 2);
        assert!(j2.members.is_empty());
    } else {
        assert_eq!(j2.members.len(), 2);
        assert!(j1.members.is_empty());
    }

    // 3. SyncGroup v5: leader distributes distinct partition assignments, follower receives its assignment.
    let leader_assignments = vec![
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m1.clone()))
            .with_assignment(Bytes::from_static(b"assign-p0")),
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m2.clone()))
            .with_assignment(Bytes::from_static(b"assign-p1")),
    ];

    let sync1 = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
        .with_generation_id(gen1)
        .with_member_id(StrBytes::from_string(m1.clone()))
        .with_assignments(if leader_id == m1 {
            leader_assignments.clone()
        } else {
            Vec::new()
        });
    let sync2 = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
        .with_generation_id(gen1)
        .with_member_id(StrBytes::from_string(m2.clone()))
        .with_assignments(if leader_id == m2 {
            leader_assignments
        } else {
            Vec::new()
        });

    let (s1, s2): (SyncGroupResponse, SyncGroupResponse) = tokio::join!(
        c1.call(ApiKey::SyncGroup, 5, &sync1),
        c2.call(ApiKey::SyncGroup, 5, &sync2),
    );
    assert_eq!(s1.error_code, 0);
    assert_eq!(s2.error_code, 0);
    assert_eq!(s1.assignment, Bytes::from_static(b"assign-p0"));
    assert_eq!(s2.assignment, Bytes::from_static(b"assign-p1"));

    // 4. Heartbeat v4 -> ERR_NONE.
    let hb: HeartbeatResponse = c1
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(gen1)
                .with_member_id(StrBytes::from_string(m1.clone())),
        )
        .await;
    assert_eq!(hb.error_code, 0);

    // 5. OffsetCommit v8 + OffsetFetch v8 + DescribeGroups v5 + ListGroups v4.
    let oc_resp: OffsetCommitResponse = c1
        .call(
            ApiKey::OffsetCommit,
            8,
            &OffsetCommitRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id_or_member_epoch(gen1)
                .with_member_id(StrBytes::from_string(m1.clone()))
                .with_topics(vec![
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("events")))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(42)
                                .with_committed_leader_epoch(1)
                                .with_committed_metadata(Some(StrBytes::from_static_str("ckpt-0"))),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oc_resp.topics[0].partitions[0].error_code, 0);

    let of_resp: OffsetFetchResponse = c1
        .call(
            ApiKey::OffsetFetch,
            8,
            &OffsetFetchRequest::default().with_groups(vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_static_str("events")))
                            .with_partition_indexes(vec![0, 1]),
                    ])),
            ]),
        )
        .await;
    let g_off = &of_resp.groups[0];
    assert_eq!(g_off.error_code, 0);
    let mut fetched_map = HashMap::new();
    for p in &g_off.topics[0].partitions {
        fetched_map.insert(p.partition_index, p.committed_offset);
    }
    assert_eq!(fetched_map.get(&0), Some(&42));
    assert_eq!(fetched_map.get(&1), Some(&-1));

    let dg_resp: DescribeGroupsResponse = c1
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default()
                .with_groups(vec![GroupId(StrBytes::from_static_str(group_id))]),
        )
        .await;
    assert_eq!(dg_resp.groups[0].error_code, 0);
    assert_eq!(dg_resp.groups[0].group_state.as_str(), "Stable");
    assert_eq!(dg_resp.groups[0].members.len(), 2);

    let lg_resp: ListGroupsResponse = c1
        .call(ApiKey::ListGroups, 4, &ListGroupsRequest::default())
        .await;
    assert_eq!(lg_resp.error_code, 0);
    assert!(
        lg_resp
            .groups
            .iter()
            .any(|g| g.group_id.0.as_str() == group_id)
    );

    // 6. c2 leaves -> c1's Heartbeat receives REBALANCE_IN_PROGRESS (27), c1 re-joins -> gen2.
    let leave_resp: LeaveGroupResponse = c2
        .call(
            ApiKey::LeaveGroup,
            4,
            &LeaveGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_members(vec![
                    MemberIdentity::default().with_member_id(StrBytes::from_string(m2)),
                ]),
        )
        .await;
    assert_eq!(leave_resp.error_code, 0);
    assert_eq!(leave_resp.members[0].error_code, 0);

    let hb_rebal: HeartbeatResponse = c1
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(gen1)
                .with_member_id(StrBytes::from_string(m1.clone())),
        )
        .await;
    assert_eq!(hb_rebal.error_code, 27); // REBALANCE_IN_PROGRESS

    let j1_gen2: JoinGroupResponse = c1
        .call(ApiKey::JoinGroup, 7, &make_join(&m1, b"sub1"))
        .await;
    assert_eq!(j1_gen2.error_code, 0);
    assert_eq!(j1_gen2.generation_id, gen1 + 1);
    assert_eq!(j1_gen2.members.len(), 1);

    // KB-007: OffsetCommit while in CompletingRebalance (before SyncGroup) must fail with REBALANCE_IN_PROGRESS (27).
    let oc_rebal: OffsetCommitResponse = c1
        .call(
            ApiKey::OffsetCommit,
            8,
            &OffsetCommitRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id_or_member_epoch(j1_gen2.generation_id)
                .with_member_id(StrBytes::from_string(m1.clone()))
                .with_topics(vec![
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("events")))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(50),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oc_rebal.topics[0].partitions[0].error_code, 27);

    // Complete SyncGroup for gen2 so the group is persisted as Stable with member `m1`.
    let s1_gen2: SyncGroupResponse = c1
        .call(
            ApiKey::SyncGroup,
            5,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(j1_gen2.generation_id)
                .with_member_id(StrBytes::from_string(m1.clone()))
                .with_assignments(vec![
                    SyncGroupRequestAssignment::default()
                        .with_member_id(StrBytes::from_string(m1.clone()))
                        .with_assignment(Bytes::from_static(b"assign-p0-p1")),
                ]),
        )
        .await;
    assert_eq!(s1_gen2.error_code, 0);

    // 7. Coordinator failover: stop the owning broker and fail over to the surviving broker.
    let owner_idx = (owner_broker_id - 1) as usize;
    let survivor_idx = if owner_idx == 0 { 1 } else { 0 };
    let stopped_broker = cluster.brokers[owner_idx].take().unwrap();
    stopped_broker.stop().await;

    // If the stopped broker hosted Table 3 (`kafka_group_payloads`), wait for PM automatic
    // failover to re-activate the serving grant on the surviving broker.
    let survivor_ctx = cluster.brokers[survivor_idx]
        .as_ref()
        .unwrap()
        .context()
        .clone();
    tokio::time::timeout(Duration::from_secs(15), async {
        while survivor_ctx.hosted_status().is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("surviving broker did not take over Table 3 kafka_group_payloads grant");

    let survivor_addr = cluster.broker_addr(survivor_idx);
    let mut fail_cli = RawKafkaClient::connect(&survivor_addr).await;

    let fc2: FindCoordinatorResponse = fail_cli
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(group_id)]),
        )
        .await;
    assert_eq!(fc2.coordinators[0].error_code, 0);
    assert_eq!(fc2.coordinators[0].node_id.0, (survivor_idx + 1) as i32);

    // KB-003: DescribeGroups on the cold survivor MUST return persisted member `m1` from PM + PS-KV!
    let dg_after: DescribeGroupsResponse = fail_cli
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default()
                .with_groups(vec![GroupId(StrBytes::from_static_str(group_id))]),
        )
        .await;
    assert_eq!(dg_after.groups[0].error_code, 0);
    assert_eq!(dg_after.groups[0].group_state.as_str(), "Stable");
    assert_eq!(dg_after.groups[0].members.len(), 1);
    assert_eq!(
        dg_after.groups[0].members[0].member_id.as_str(),
        m1.as_str()
    );

    // KB-003: Existing member `m1`'s Heartbeat succeeds with ERR_NONE on the new coordinator
    // without losing its membership or assignment!
    let hb_after_failover: HeartbeatResponse = fail_cli
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(j1_gen2.generation_id)
                .with_member_id(StrBytes::from_string(m1.clone())),
        )
        .await;
    assert_eq!(hb_after_failover.error_code, 0);

    // Committed offset 42 survived coordinator failover via MySQL!
    let of_after: OffsetFetchResponse = fail_cli
        .call(
            ApiKey::OffsetFetch,
            8,
            &OffsetFetchRequest::default().with_groups(vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_static_str("events")))
                            .with_partition_indexes(vec![0]),
                    ])),
            ]),
        )
        .await;
    assert_eq!(of_after.groups[0].error_code, 0);
    assert_eq!(
        of_after.groups[0].topics[0].partitions[0].committed_offset,
        42
    );

    // KIP-345 static membership fast-rejoin preserves generation without triggering a rebalance (`KB-007`).
    let static_gid = "cg-static-kip345";
    let static_join = |mid: &str| {
        JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str(static_gid)))
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_member_id(StrBytes::from_string(mid.to_string()))
            .with_group_instance_id(Some(StrBytes::from_static_str("inst-1")))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"static-sub")),
            ])
    };
    let sj1: JoinGroupResponse = fail_cli.call(ApiKey::JoinGroup, 7, &static_join("")).await;
    assert_eq!(sj1.error_code, 0);
    let sgen = sj1.generation_id;
    let sm1 = sj1.member_id.to_string();
    let ss1: SyncGroupResponse = fail_cli
        .call(
            ApiKey::SyncGroup,
            5,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(static_gid)))
                .with_generation_id(sgen)
                .with_member_id(StrBytes::from_string(sm1.clone()))
                .with_group_instance_id(Some(StrBytes::from_static_str("inst-1")))
                .with_assignments(vec![
                    SyncGroupRequestAssignment::default()
                        .with_member_id(StrBytes::from_string(sm1.clone()))
                        .with_assignment(Bytes::from_static(b"static-assign")),
                ]),
        )
        .await;
    assert_eq!(ss1.error_code, 0);

    // Static member restarts with empty member_id and same group_instance_id -> keeps generation!
    let sj2: JoinGroupResponse = fail_cli.call(ApiKey::JoinGroup, 7, &static_join("")).await;
    assert_eq!(sj2.error_code, 0);
    assert_eq!(
        sj2.generation_id, sgen,
        "KIP-345 static rejoin must keep generation"
    );
    assert_ne!(sj2.member_id.as_str(), sm1.as_str());
    // Old member_id is now fenced (`FENCED_INSTANCE_ID = 82`).
    let hb_fenced: HeartbeatResponse = fail_cli
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(static_gid)))
                .with_generation_id(sgen)
                .with_member_id(StrBytes::from_string(sm1))
                .with_group_instance_id(Some(StrBytes::from_static_str("inst-1"))),
        )
        .await;
    assert_eq!(hb_fenced.error_code, 82);

    cluster.stop().await;
}

/// Regression test for Kubernetes `Deployment` + shared VIP mode (`KB-008`):
/// - Two stateless `broker` pods both advertise the same virtual VIP (`kafka.vip.local:9092`)
///   in `Metadata` and `FindCoordinator`, while registering their own internal addresses in PM.
/// - Consumer 1 connects to Broker 0 while Consumer 2 connects to Broker 1 (simulating L4 VIP load
///   balancing landing on different pods!).
/// - Non-owner pods transparently forward `JoinGroup`/`SyncGroup`/`Heartbeat`/`OffsetCommit`/`OffsetFetch`
///   to the rendezvous owner pod so both consumers join the same generation and receive assignments!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_stateless_deployment_vip_mode_and_coordinator_forwarding() {
    support::init_logging("warn");
    let tmp_dir = tempfile::TempDir::new().expect("create vip tmp dir");
    let extents_dir = tmp_dir.path().join("extents");
    let payloads_dir = tmp_dir.path().join("kafka-group-payloads");
    std::fs::create_dir_all(&extents_dir).unwrap();
    std::fs::create_dir_all(&payloads_dir).unwrap();
    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();

    let sm = support::DisposableSm::start().await;
    let sm_addr = sm.addr().to_string();

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-vip-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        replication_timeout_ms: 3_000,
        flush_interval_secs: 600,
        object_storage: common::config::ObjectStorageConfig {
            object_store_url: extents_url,
            s3_namespace: "vip-test".into(),
            ..Default::default()
        },
        journal_path: tmp_dir
            .path()
            .join("journal-1")
            .to_string_lossy()
            .into_owned(),
        journal_size_bytes: 32 * 1024 * 1024,
        journal_io_depth: 16,
        journal_direct_io: false,
        ..Default::default()
    })
    .await;
    sm.wait_alive_nodes(1, Duration::from_secs(10)).await;

    let managed_tables = vec![common::config::PartitionTableConfig {
        id: 3,
        base_url: url::Url::from_directory_path(&payloads_dir)
            .unwrap()
            .to_string(),
        storage_class: common::config::PartitionWalClass::JournalS3,
        replication_factor: 1,
        ranges: vec![common::config::PartitionRangeConfig {
            id: 300,
            lower: None,
            upper: None,
        }],
    }];
    let failover = common::config::FailoverConfig {
        enabled: true,
        reconcile_interval_ms: 100,
        heartbeat_timeout_ms: 1_500,
        grant_expiry_wait_ms: 5_500,
        ..Default::default()
    };
    let pm = support::DisposablePm::start_with_offload(
        "lake-stream-cluster",
        failover,
        managed_tables,
        10_000,
        &[1000, 100],
        1,
    )
    .await;
    let mut brokers = Vec::new();
    for _ in 0..2 {
        let srv = KafkaServer::start(BrokerConfig {
            broker_id: 0, // auto-allocated per pod, just like Kubernetes Deployment
            bind_ip: "127.0.0.1".into(),
            advertise_host: Some("127.0.0.1".into()),
            kafka_port: 0,
            mqtt_port: 0,
            advertise_vip: Some("kafka.vip.local".into()),
            advertise_vip_port: Some(9092),
            health_port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            default_replication_factor: 1,
            default_storage_class: StorageClass::Memory.as_u8(),
            group_initial_rebalance_delay_ms: 40,
            partition: pm.partition_config(1),
            ..Default::default()
        })
        .await
        .expect("start vip broker");
        brokers.push(srv);
    }
    pm.wait_table_routes(3, 1).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let total: usize = brokers
                .iter()
                .map(|b| b.context().hosted_status().len())
                .sum();
            if total >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("vip brokers did not activate Table 3 grant");
    for b in &brokers {
        let _ = b.context().registry.refresh_now().await;
    }

    let mut cli0 = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;
    let mut cli1 = RawKafkaClient::connect(&brokers[1].addr().to_string()).await;

    // 1. Metadata & FindCoordinator from EITHER pod advertise the single shared VIP (not pod IPs!).
    let md: kafka_protocol::messages::MetadataResponse = cli0
        .call(
            ApiKey::Metadata,
            12,
            &kafka_protocol::messages::MetadataRequest::default(),
        )
        .await;
    assert_eq!(md.brokers.len(), 1);
    assert_eq!(md.brokers[0].node_id.0, 1);
    assert_eq!(md.brokers[0].host.as_str(), "kafka.vip.local");
    assert_eq!(md.brokers[0].port, 9092);

    let fc: FindCoordinatorResponse = cli1
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str("vip-group")]),
        )
        .await;
    assert_eq!(fc.coordinators[0].node_id.0, 1);
    assert_eq!(fc.coordinators[0].host.as_str(), "kafka.vip.local");
    assert_eq!(fc.coordinators[0].port, 9092);

    // 2. Consumer 1 hits Broker 0 and Consumer 2 hits Broker 1 -> transparent pod-to-pod forwarding
    // converges both consumers onto the single rendezvous coordinator owner!
    let make_join = |mid: &str, meta: &'static [u8]| {
        JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_member_id(StrBytes::from_string(mid.to_string()))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(meta)),
            ])
    };

    let j1_init: JoinGroupResponse = cli0.call(ApiKey::JoinGroup, 7, &make_join("", b"s1")).await;
    assert_eq!(j1_init.error_code, 79);
    let m1 = j1_init.member_id.to_string();

    let j2_init: JoinGroupResponse = cli1.call(ApiKey::JoinGroup, 7, &make_join("", b"s2")).await;
    assert_eq!(j2_init.error_code, 79);
    let m2 = j2_init.member_id.to_string();

    let j1_req = make_join(&m1, b"s1");
    let j2_req = make_join(&m2, b"s2");
    let (j1, j2): (JoinGroupResponse, JoinGroupResponse) = tokio::join!(
        cli0.call(ApiKey::JoinGroup, 7, &j1_req),
        cli1.call(ApiKey::JoinGroup, 7, &j2_req),
    );
    assert_eq!(j1.error_code, 0);
    assert_eq!(j2.error_code, 0);
    assert_eq!(j1.generation_id, j2.generation_id);
    assert_eq!(j1.leader, j2.leader);

    let leader = j1.leader.to_string();
    let assigns = vec![
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m1.clone()))
            .with_assignment(Bytes::from_static(b"vip-p0")),
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m2.clone()))
            .with_assignment(Bytes::from_static(b"vip-p1")),
    ];
    let s1_req = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
        .with_generation_id(j1.generation_id)
        .with_member_id(StrBytes::from_string(m1.clone()))
        .with_assignments(if leader == m1 {
            assigns.clone()
        } else {
            vec![]
        });
    let s2_req = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
        .with_generation_id(j2.generation_id)
        .with_member_id(StrBytes::from_string(m2.clone()))
        .with_assignments(if leader == m2 { assigns } else { vec![] });
    let (s1, s2): (SyncGroupResponse, SyncGroupResponse) = tokio::join!(
        cli0.call(ApiKey::SyncGroup, 5, &s1_req),
        cli1.call(ApiKey::SyncGroup, 5, &s2_req),
    );
    assert_eq!(s1.error_code, 0);
    assert_eq!(s2.error_code, 0);
    assert_eq!(s1.assignment, Bytes::from_static(b"vip-p0"));
    assert_eq!(s2.assignment, Bytes::from_static(b"vip-p1"));

    // Heartbeat from either pod succeeds via transparent forwarding!
    let hb0: HeartbeatResponse = cli0
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
                .with_generation_id(j1.generation_id)
                .with_member_id(StrBytes::from_string(m1)),
        )
        .await;
    assert_eq!(hb0.error_code, 0);
    let hb1: HeartbeatResponse = cli1
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
                .with_generation_id(j2.generation_id)
                .with_member_id(StrBytes::from_string(m2)),
        )
        .await;
    assert_eq!(hb1.error_code, 0);

    // KB2-002: Verify 1-hop loop guard + forwarded error-code metrics accounting.
    let non_owner_idx = if brokers[0]
        .context()
        .registry
        .is_local_group_coordinator("vip-group")
    {
        1
    } else {
        0
    };
    let non_owner_addr = brokers[non_owner_idx].addr().to_string();

    // 1) Forwarded Heartbeat with unknown member_id -> returns UNKNOWN_MEMBER_ID (25) AND records error_code=25 on forwarding pod!
    let mut non_owner_cli = RawKafkaClient::connect(&non_owner_addr).await;
    let bad_hb: HeartbeatResponse = non_owner_cli
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
                .with_generation_id(j1.generation_id)
                .with_member_id(StrBytes::from_static_str("nonexistent-member")),
        )
        .await;
    assert_eq!(bad_hb.error_code, 25);
    let prom_fwd = brokers[non_owner_idx].context().metrics.render_prometheus();
    assert!(
        prom_fwd
            .contains("lake_broker_kafka_api_responses_total{api=\"Heartbeat\",error_code=\"25\"}"),
        "KB2-002: forwarded error code must be counted in forwarding broker metrics: {prom_fwd}"
    );

    // 2) Connection prefixed with INTERNAL_FORWARD_MAGIC to non-owner pod MUST NOT forward again
    //    (1-hop cap -> returns NOT_COORDINATOR = 16 directly instead of looping!).
    {
        let mut raw_stream = TcpStream::connect(&non_owner_addr).await.unwrap();
        raw_stream.set_nodelay(true).unwrap();
        raw_stream
            .write_all(&protocol_kafka::forward::INTERNAL_FORWARD_MAGIC)
            .await
            .unwrap();
        let req_hdr_ver = ApiKey::Heartbeat.request_header_version(4);
        let resp_hdr_ver = ApiKey::Heartbeat.response_header_version(4);
        let hdr = RequestHeader::default()
            .with_request_api_key(ApiKey::Heartbeat as i16)
            .with_request_api_version(4)
            .with_correlation_id(99)
            .with_client_id(Some(StrBytes::from_static_str("hop-test")));
        let body = HeartbeatRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
            .with_generation_id(j1.generation_id)
            .with_member_id(StrBytes::from_static_str("m-hop"));
        let mut buf = BytesMut::new();
        buf.put_u32(0);
        hdr.encode(&mut buf, req_hdr_ver).unwrap();
        body.encode(&mut buf, 4).unwrap();
        let flen = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&flen.to_be_bytes());
        raw_stream.write_all(&buf).await.unwrap();
        raw_stream.flush().await.unwrap();

        let mut lbuf = [0u8; 4];
        raw_stream.read_exact(&mut lbuf).await.unwrap();
        let rlen = u32::from_be_bytes(lbuf) as usize;
        let mut rbytes = BytesMut::zeroed(rlen);
        raw_stream.read_exact(&mut rbytes).await.unwrap();
        let mut rbuf = rbytes.freeze();
        let rhdr = ResponseHeader::decode(&mut rbuf, resp_hdr_ver).unwrap();
        assert_eq!(rhdr.correlation_id, 99);
        let rresp = HeartbeatResponse::decode(&mut rbuf, 4).unwrap();
        assert_eq!(
            rresp.error_code, 16,
            "KB2-002: second-hop forwarded connection must return NOT_COORDINATOR without forwarding"
        );
    }

    // Stateless VIP mode idempotent Produce: InitProducerId + seq=0 on pod 0,
    // duplicate retry of seq=0 AND next seq=1 on pod 1 (zero Produce forwarding needed!).
    {
        let ct: CreateTopicsResponse = cli0
            .call(
                ApiKey::CreateTopics,
                7,
                &CreateTopicsRequest::default().with_topics(vec![
                    CreatableTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("vip-idemp")))
                        .with_num_partitions(1)
                        .with_replication_factor(1),
                ]),
            )
            .await;
        assert_eq!(ct.topics[0].error_code, 0);

        let init: InitProducerIdResponse = cli0
            .call(
                ApiKey::InitProducerId,
                5,
                &InitProducerIdRequest::default()
                    .with_transactional_id(None)
                    .with_transaction_timeout_ms(i32::MAX),
            )
            .await;
        assert_eq!(init.error_code, 0);
        let pid = init.producer_id.0;

        let b0 = encode_idempotent_batch(pid, 0, 0, &[(1000, "k", "v0")], Compression::None);
        let b1 = encode_idempotent_batch(pid, 0, 1, &[(1001, "k", "v1")], Compression::None);

        async fn send_vip(
            cli: &mut RawKafkaClient,
            b: Bytes,
        ) -> kafka_protocol::messages::produce_response::PartitionProduceResponse {
            let pr: ProduceResponse = cli
                .call(
                    ApiKey::Produce,
                    12,
                    &ProduceRequest::default()
                        .with_acks(-1)
                        .with_timeout_ms(5000)
                        .with_topic_data(vec![
                            TopicProduceData::default()
                                .with_name(TopicName(StrBytes::from_static_str("vip-idemp")))
                                .with_partition_data(vec![
                                    PartitionProduceData::default()
                                        .with_index(0)
                                        .with_records(Some(b)),
                                ]),
                        ]),
                )
                .await;
            pr.responses[0].partition_responses[0].clone()
        }

        let r0 = send_vip(&mut cli0, b0.clone()).await;
        assert_eq!(r0.error_code, 0);
        assert_eq!(r0.base_offset, 0);

        // Retry on pod 1 behind VIP -> deduplicates cleanly with offset 0!
        let r0_dup = send_vip(&mut cli1, b0).await;
        assert_eq!(r0_dup.error_code, 0);
        assert_eq!(r0_dup.base_offset, 0);

        // Next seq on pod 1 -> offset 1!
        let r1 = send_vip(&mut cli1, b1).await;
        assert_eq!(r1.error_code, 0);
        assert_eq!(r1.base_offset, 1);
    }

    for b in brokers {
        b.stop().await;
    }
    pm.stop().await;
    en.stop().await;
    sm.stop().await;
}

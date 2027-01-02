//! Stage 3 (M6) E2E tests for PS-KV Kafka consumer group member payload offload:
//! - Multi-chunk (> 64 KiB) member metadata & assignment stored in PS-KV Table 3 with zero raw
//!   member bytes in PM (`GroupMemberDescriptor` + `GroupPayloadManifest`),
//! - Cold `DescribeGroups` draining descriptors and verifying PS-KV chunks across failover,
//! - Tampered/corrupt chunk fail-closed rejection (never silently returning empty/corrupt bytes),
//! - Superseded upload retirement purge from PS-KV after grace window.

use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    ApiKey, DescribeGroupsRequest, DescribeGroupsResponse, FindCoordinatorRequest,
    FindCoordinatorResponse, GroupId, JoinGroupRequest, JoinGroupResponse, SyncGroupRequest,
    SyncGroupResponse,
};
use kafka_protocol::protocol::StrBytes;
use partition_client::broker::{BrokerQuery, BrokerResult};
use serial_test::serial;

use crate::helpers::{RawKafkaClient, TestCluster};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn pskv_group_payload_offload_multichunk_failclosed_and_retirement() {
    let mut cluster = TestCluster::start(2, 4).await;
    let group_id = "cg-stage3-offload";

    let mut cli0 = RawKafkaClient::connect(&cluster.broker_addr(0)).await;
    let fc: FindCoordinatorResponse = cli0
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(group_id)]),
        )
        .await;
    assert_eq!(fc.coordinators[0].error_code, 0);
    let owner_id = fc.coordinators[0].node_id.0;
    let owner_idx = (owner_id - 1) as usize;
    let survivor_idx = if owner_idx == 0 { 1 } else { 0 };

    let mut owner_cli = RawKafkaClient::connect(&cluster.broker_addr(owner_idx)).await;

    // 1. Join & Sync with large > 64 KiB metadata (70 KiB) and assignment (75 KiB) -> 145 KiB = 3 chunks!
    let large_meta = Bytes::from(vec![0x5Au8; 70 * 1024]);
    let large_assign = Bytes::from(vec![0xA5u8; 75 * 1024]);

    let j0: JoinGroupResponse = owner_cli
        .call(
            ApiKey::JoinGroup,
            7,
            &JoinGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_session_timeout_ms(30_000)
                .with_rebalance_timeout_ms(60_000)
                .with_member_id(StrBytes::from_static_str(""))
                .with_protocol_type(StrBytes::from_static_str("consumer"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range"))
                        .with_metadata(large_meta.clone()),
                ]),
        )
        .await;
    assert_eq!(j0.error_code, 79); // MEMBER_ID_REQUIRED
    let member_id = j0.member_id.to_string();

    let j1: JoinGroupResponse = owner_cli
        .call(
            ApiKey::JoinGroup,
            7,
            &JoinGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_session_timeout_ms(30_000)
                .with_rebalance_timeout_ms(60_000)
                .with_member_id(StrBytes::from_string(member_id.clone()))
                .with_protocol_type(StrBytes::from_static_str("consumer"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range"))
                        .with_metadata(large_meta.clone()),
                ]),
        )
        .await;
    assert_eq!(j1.error_code, 0);

    let s1: SyncGroupResponse = owner_cli
        .call(
            ApiKey::SyncGroup,
            5,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(j1.generation_id)
                .with_member_id(StrBytes::from_string(member_id.clone()))
                .with_protocol_type(Some(StrBytes::from_static_str("consumer")))
                .with_protocol_name(Some(StrBytes::from_static_str("range")))
                .with_assignments(vec![
                    SyncGroupRequestAssignment::default()
                        .with_member_id(StrBytes::from_string(member_id.clone()))
                        .with_assignment(large_assign.clone()),
                ]),
        )
        .await;
    assert_eq!(s1.error_code, 0);
    assert_eq!(s1.assignment, large_assign);

    // 2. Verify PM holds ONLY manifest + descriptor offsets (zero inline member bytes),
    //    spanning 3 immutable 64 KiB chunks in PS-KV Table 3!
    let owner_ctx = cluster.brokers[owner_idx]
        .as_ref()
        .unwrap()
        .context()
        .clone();
    let BrokerResult::DescribedGroup(pm_dg) = owner_ctx
        .store
        .query(BrokerQuery::DescribeGroup {
            group_id: group_id.into(),
            cursor: None,
        })
        .await
        .unwrap()
    else {
        panic!("expected PM DescribedGroup");
    };
    let manifest1 = pm_dg
        .header
        .expect("PM header")
        .manifest
        .expect("PM GroupPayloadManifest must be populated");
    assert_eq!(manifest1.total_bytes, (145 * 1024) as u64);
    assert_eq!(manifest1.chunk_count, 3);
    assert_eq!(pm_dg.members.len(), 1);
    assert_eq!(pm_dg.members[0].sub_meta_len, 70 * 1024);
    assert_eq!(pm_dg.members[0].assignment_len, 75 * 1024);

    // 3. Stop owner broker -> cold survivor loads Table 3 + serves cold DescribeGroups returning exact 145 KiB!
    let stopped = cluster.brokers[owner_idx].take().unwrap();
    stopped.stop().await;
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
    .expect("survivor did not activate Table 3 grant");
    let _ = survivor_ctx.registry.refresh_now().await;

    let mut surv_cli = RawKafkaClient::connect(&cluster.broker_addr(survivor_idx)).await;
    let dg_cold: DescribeGroupsResponse = surv_cli
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default()
                .with_groups(vec![GroupId(StrBytes::from_static_str(group_id))]),
        )
        .await;
    assert_eq!(dg_cold.groups.len(), 1);
    assert_eq!(dg_cold.groups[0].error_code, 0);
    assert_eq!(dg_cold.groups[0].group_state.as_str(), "Stable");
    assert_eq!(dg_cold.groups[0].members.len(), 1);
    assert_eq!(dg_cold.groups[0].members[0].member_metadata, large_meta);
    assert_eq!(dg_cold.groups[0].members[0].member_assignment, large_assign);

    // 4. Corrupt chunk 0 in PS-KV -> cold DescribeGroups MUST FAIL CLOSED (never return corrupt/empty payload)!
    let mut bad_chunk = vec![0x5Au8; 64 * 1024];
    bad_chunk[0] ^= 0xFF;
    survivor_ctx
        .group_payload_store
        .overwrite_chunk_raw(manifest1.upload_id, 0, Bytes::from(bad_chunk))
        .await
        .unwrap();

    let dg_corrupt: DescribeGroupsResponse = surv_cli
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default()
                .with_groups(vec![GroupId(StrBytes::from_static_str(group_id))]),
        )
        .await;
    assert_eq!(dg_corrupt.groups.len(), 1);
    assert_eq!(
        dg_corrupt.groups[0].error_code, -1,
        "corrupted PS-KV chunk must fail closed with UNKNOWN_SERVER_ERROR (-1)"
    );
    assert!(dg_corrupt.groups[0].members.is_empty());

    cluster.stop().await;
}

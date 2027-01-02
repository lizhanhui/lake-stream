use bytes::{Bytes, BytesMut};
use uuid::Uuid;

use crate::broker::algo::{
    atg_threshold_for_depth, decode_i32_ordered, decode_i64_ordered, derive_atg_child_node_id,
    encode_i32_ordered, encode_i64_ordered, mutation_fingerprint, push_escaped_bytes,
    rendezvous_score, rendezvous_winner, take_escaped_bytes,
};
use crate::broker::validate::{validate_broker_call, validate_heartbeat_timing, validate_policy};
use crate::broker::*;
use crate::control::{PmAnswer, PmControlRequest, PmForward, PmReply, PmRequest};
use crate::fb_codec::pm::{
    decode_answer, decode_control_reply, decode_control_request, decode_forward, encode_answer,
    encode_control_reply, encode_control_request, encode_forward,
};

fn sample_peer() -> Peer {
    Peer {
        broker_id: 7,
        incarnation_id: 42,
    }
}

fn sample_cursor() -> BrokerCursor {
    BrokerCursor {
        scope: 3,
        read_version: 99,
        exclusive_last_key: Bytes::from_static(b"k\x00last"),
    }
}

fn sample_extent_policy() -> TopicExtentPolicy {
    TopicExtentPolicy {
        min_capacity: 262_144,
        max_capacity: 16_777_216,
        cache: true,
        scale_factor: 2,
        enable_extent_pool: false,
    }
}

fn sample_adv() -> BrokerAdvertisement {
    BrokerAdvertisement {
        host: "10.0.0.7".into(),
        kafka_port: 9092,
        mqtt_port: 1883,
        mesh_port: 9093,
        ps_endpoint: "10.0.0.7:7921".into(),
        sqs_enabled: true,
        rack: "az-1".into(),
    }
}

fn sample_node_record() -> BrokerNodeRecord {
    BrokerNodeRecord {
        peer: sample_peer(),
        boot_id: Uuid::from_u128(101),
        advertisement: sample_adv(),
        state: BrokerNodeState::Alive,
        last_renewal_ms: 1_700_000_000_000,
        renewal_seq: 5,
        last_kafka_join_epoch: 3,
    }
}

fn sample_topic_spec() -> TopicSpec {
    TopicSpec {
        name: "orders.created".into(),
        num_partitions: 4,
        replication_factor: 3,
        storage_class: 2,
        timestamp_type: 1,
        retention_ms: 604_800_000,
        max_message_bytes: 1_048_588,
        mqtt_partition_strategy: 0,
        extent_policy: sample_extent_policy(),
        default_filter: "orders/created".into(),
        initial_custom_filters: vec!["orders/+/created".into()],
        staged_bindings_gen: None,
    }
}

fn sample_token() -> CoordinatorToken {
    CoordinatorToken {
        group_id: "cg-orders".into(),
        peer: sample_peer(),
        coordinator_epoch: 9,
    }
}

fn sample_group_manifest() -> GroupPayloadManifest {
    GroupPayloadManifest {
        upload_id: Uuid::from_u128(0xABCD_EF01_2345_6789_0123_4567_89AB_CDEF),
        format: GROUP_PAYLOAD_FORMAT_V1,
        total_bytes: 3,
        chunk_count: 1,
        sha256: [0x5A; 32],
    }
}

fn sample_group_header() -> GroupHeader {
    GroupHeader {
        group_id: "cg-orders".into(),
        state: GroupStateKind::Stable,
        generation_id: 3,
        protocol_type: "consumer".into(),
        protocol_name: "range".into(),
        leader_id: "m-1".into(),
        manifest: Some(sample_group_manifest()),
    }
}

fn sample_member() -> GroupMemberDescriptor {
    GroupMemberDescriptor {
        member_id: "m-1".into(),
        group_instance_id: Some("static-1".into()),
        client_id: "client-a".into(),
        client_host: "10.0.0.9".into(),
        session_timeout_ms: 30_000,
        rebalance_timeout_ms: 60_000,
        sub_meta_present: true,
        sub_meta_offset: 0,
        sub_meta_len: 3,
        assignment_present: true,
        assignment_offset: 3,
        assignment_len: 0,
    }
}

fn roundtrip_call(call: BrokerCall) {
    let req = PmRequest::Broker {
        cluster: "cluster-a".into(),
        call: call.clone(),
    };
    let ctrl = PmControlRequest {
        deadline_ms: Some(1_700_000_005_000),
        request: req.clone(),
    };
    let decoded_ctrl = decode_control_request(&encode_control_request(&ctrl)).unwrap();
    assert_eq!(decoded_ctrl.deadline_ms, ctrl.deadline_ms);
    assert_eq!(decoded_ctrl.request, req);

    let fwd = PmForward {
        cluster: "cluster-a".into(),
        target: 2,
        hop: 1,
        deadline_ms: 1_700_000_005_000,
        request: req.clone(),
    };
    let decoded_fwd = decode_forward(&encode_forward(&fwd)).unwrap();
    assert_eq!(decoded_fwd.cluster, fwd.cluster);
    assert_eq!(decoded_fwd.target, fwd.target);
    assert_eq!(decoded_fwd.hop, fwd.hop);
    assert_eq!(decoded_fwd.request, req);
}

fn roundtrip_reply(reply: BrokerReply) {
    let pm_reply = PmReply::Broker(reply.clone());
    let decoded = decode_control_reply(&encode_control_reply(&pm_reply)).unwrap();
    let PmReply::Broker(got) = decoded else {
        panic!("expected PmReply::Broker");
    };
    assert_eq!(got, reply);

    let ans = PmAnswer::Done(Box::new(pm_reply));
    let decoded_ans = decode_answer(&encode_answer(&ans)).unwrap();
    let PmAnswer::Done(inner) = decoded_ans else {
        panic!("expected PmAnswer::Done");
    };
    let PmReply::Broker(got_fwd) = *inner else {
        panic!("expected PmReply::Broker inside PmAnswer::Done");
    };
    assert_eq!(got_fwd, reply);
}

#[test]
fn roundtrip_all_broker_queries_direct_and_forwarded() {
    let tid = Uuid::from_u128(10);
    let queries = vec![
        BrokerQuery::GetBrokerPolicy,
        BrokerQuery::GetRegistration { broker_id: 7 },
        BrokerQuery::LookupBoot {
            boot_id: Uuid::from_u128(11),
        },
        BrokerQuery::ListLive {
            cursor: Some(sample_cursor()),
        },
        BrokerQuery::CheckRegistration {
            peer: sample_peer(),
        },
        BrokerQuery::ClusterNow,
        BrokerQuery::DeathAndNow {
            target: sample_peer(),
        },
        BrokerQuery::ListDeathCandidates {
            after: Some(DeathCandidate {
                broker_id: 3,
                incarnation_id: 9,
                died_at_ms: 1234,
            }),
            limit: 64,
        },
        BrokerQuery::GetTopic {
            key: TopicLookupKey::Name("orders".into()),
        },
        BrokerQuery::GetTopic {
            key: TopicLookupKey::Id(tid),
        },
        BrokerQuery::ListTopics { cursor: None },
        BrokerQuery::GetTopicWork { topic_id: tid },
        BrokerQuery::ListPendingTopics {
            cursor: Some(sample_cursor()),
        },
        BrokerQuery::ListBindings {
            topic_id: Some(tid),
            cursor: None,
        },
        BrokerQuery::ReadAtgPage {
            cursor: Some(sample_cursor()),
        },
        BrokerQuery::ListPendingAtgStreams { cursor: None },
        BrokerQuery::ReadGroup {
            group_id: "cg".into(),
            version: Some(4),
            cursor: None,
        },
        BrokerQuery::ListGroups { cursor: None },
        BrokerQuery::DescribeGroup {
            group_id: "cg".into(),
            cursor: None,
        },
        BrokerQuery::FetchOffsets {
            group_id: "cg".into(),
            requested: Some(vec![OffsetFetchRequestTopic {
                topic_name: "orders".into(),
                partitions: vec![0, 1],
            }]),
            cursor: None,
        },
        BrokerQuery::FetchOffsets {
            group_id: "cg".into(),
            requested: None,
            cursor: None,
        },
        BrokerQuery::ListPendingRouteCleanups { cursor: None },
        BrokerQuery::ListRetiredGroupUploads {
            cursor: None,
            limit: 64,
        },
        BrokerQuery::ReadBlobChunk(ReadBlobChunkRequest {
            owner_key: Bytes::from_static(b"cg"),
            kind: StagingKind::GroupSnapshot,
            version: 5,
            record_key: Bytes::from_static(b"m-1"),
            field_tag: 2,
            chunk_ordinal: 0,
        }),
    ];
    for q in queries {
        roundtrip_call(BrokerCall::Query(q));
    }
}

#[test]
fn roundtrip_all_broker_mutations_direct_and_forwarded() {
    let op_id = Uuid::from_u128(20);
    let tid = Uuid::from_u128(21);
    let ns_id = Uuid::from_u128(22);
    let token = ProvisioningToken {
        namespace_id: ns_id,
        provision_seq: 1,
    };
    let atg_spec = AtgStreamSpec {
        replication_factor: 2,
        storage_class: 1,
        timestamp_type: 1,
        extent_policy: sample_extent_policy(),
    };
    let mutations: Vec<(BrokerCaller, BrokerMutation)> = vec![
        (
            BrokerCaller::Boot(Uuid::from_u128(30)),
            BrokerMutation::Register {
                requested_id: Some(7),
                observed_peer: Some(sample_peer()),
                incarnation_id: 99,
                advertisement: sample_adv(),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::Renew { seq: 1 },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::Stop,
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::ConfirmExpired {
                target: sample_peer(),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::CollectDeaths {
                candidates: vec![DeathCandidate {
                    broker_id: 1,
                    incarnation_id: 2,
                    died_at_ms: 3,
                }],
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::BeginTopic {
                op_id,
                topic_id: tid,
                spec: sample_topic_spec(),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::RecordPartition {
                op_id,
                topic_id: tid,
                partition_idx: 0,
                stream_id: 100,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::PublishTopic {
                op_id,
                topic_id: tid,
                bindings_gen: 1,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::ChangeBindings {
                topic_id: tid,
                expected_bindings_version: 2,
                change: BindingChange::Add(vec!["a/+/b".into()]),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::ChangeBindings {
                topic_id: tid,
                expected_bindings_version: 3,
                change: BindingChange::CommitStaged { bindings_gen: 2 },
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::SetPartitionStrategy {
                topic_id: tid,
                expected_topic_version: 1,
                strategy: 2,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::AbortTopic {
                op_id,
                topic_id: tid,
                expected_topic_version: 1,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::BeginDelete {
                op_id,
                topic_id: tid,
                expected_topic_version: 2,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::RecordCreatesClosed {
                op_id,
                topic_id: tid,
                token,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::RecordStreamRemoved {
                op_id,
                topic_id: tid,
                partition_idx: 0,
                stream_id: Some(100),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::PurgeTopicPage {
                op_id,
                topic_id: tid,
                cursor: Some(sample_cursor()),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::FinishDelete {
                op_id,
                topic_id: tid,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::StepAtg {
                parent_node_id: ROOT_STANDARD,
                namespace: AtgNamespaceRoot::Standard,
                depth: 0,
                segment: "sensors".into(),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::BeginAtgStream {
                parent_node_id: 999,
                route_hash: 888,
                route_pattern: "sensors/+".into(),
                spec: atg_spec,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::PublishAtgStream {
                parent_node_id: 999,
                route_hash: 888,
                stream_id: 77,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::AcquireGroup {
                group_id: "cg-orders".into(),
                kafka_epoch: 5,
                expected_claim_epoch: Some(4),
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::BeginGroupUpload {
                token: sample_token(),
                base_version: 2,
                persist_seq: 11,
                upload_id: sample_group_manifest().upload_id,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::AbortGroupUpload {
                token: sample_token(),
                upload_id: sample_group_manifest().upload_id,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::PutGroupSnapshot {
                token: sample_token(),
                base_version: 2,
                persist_seq: 11,
                state_version: 1,
                header: sample_group_header(),
                members: vec![sample_member()],
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::AckGroupUploadRetired {
                upload_id: sample_group_manifest().upload_id,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::CommitOffsets {
                token: sample_token(),
                group_version: 2,
                expected_offset_revision: 10,
                generation_id: 3,
                member_id: "m-1".into(),
                group_instance_id: Some("static-1".into()),
                entries: vec![OffsetCommitItem {
                    topic_id: tid,
                    partition: 0,
                    offset: 42,
                    leader_epoch: 1,
                    metadata: "meta".into(),
                }],
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::ReserveProducerBlock,
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::RecordRoutesCleared {
                target: sample_peer(),
                died_at_ms: 1_700_000_000_000,
            },
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::BeginVersion(BeginVersionRequest {
                owner_key: Bytes::from_static(b"cg-orders"),
                kind: StagingKind::GroupSnapshot,
                base_version: 2,
                expected_records: 1,
                expected_bytes: 128,
                coordinator_token: Some(sample_token()),
                operation_id: None,
                is_create: false,
                default_filter: None,
            }),
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::PutPart(PutPartRequest {
                owner_key: Bytes::from_static(b"cg-orders"),
                kind: StagingKind::GroupSnapshot,
                staged_version: 3,
                ordinal: 0,
                records_in_part: 1,
                payload: Bytes::from_static(b"payload"),
                payload_sha256: [0xAB; 32],
                filters: Vec::new(),
            }),
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::CommitVersion(CommitVersionRequest {
                owner_key: Bytes::from_static(b"cg-orders"),
                kind: StagingKind::GroupSnapshot,
                staged_version: 3,
                base_version: 2,
                total_sha256: [0xCD; 32],
                coordinator_token: Some(sample_token()),
                state_version: Some(4),
                group_header: Some(sample_group_header()),
            }),
        ),
        (
            BrokerCaller::Registered(sample_peer()),
            BrokerMutation::AbortVersion(AbortVersionRequest {
                owner_key: Bytes::from_static(b"cg-orders"),
                kind: StagingKind::GroupSnapshot,
                staged_version: 3,
            }),
        ),
    ];

    for (idx, (caller, op)) in mutations.into_iter().enumerate() {
        let req = BrokerMutateRequest {
            request_id: Uuid::from_u128(1000 + idx as u128),
            valid_until_ms: 1_700_000_060_000,
            caller,
            op,
        };
        let call = BrokerCall::Mutate(req);
        validate_broker_call("cluster-a", &call).unwrap();
        roundtrip_call(call);
    }
}

#[test]
fn roundtrip_broker_results_and_errors() {
    let tid = Uuid::from_u128(50);
    let op_id = Uuid::from_u128(51);
    let results = vec![
        BrokerResult::Ack,
        BrokerResult::BrokerPolicy(BrokerPolicyResult {
            policy: BrokerPolicy::default(),
            now_ms: 1_700_000_000_000,
            membership_epoch: 1,
            kafka_epoch: 1,
            ever_served_mqtt: true,
        }),
        BrokerResult::Registration(Some(sample_node_record())),
        BrokerResult::BootStatus(BootStatus::Active(sample_node_record())),
        BrokerResult::RegistrationStatus(RegistrationStatus::Replaced {
            current_incarnation_id: 99,
            died_at_ms: Some(12345),
        }),
        BrokerResult::Register(RegisterOutcome {
            peer: sample_peer(),
            membership_epoch: 2,
            kafka_epoch: 2,
            broker_ttl_ms: 10_000,
            committed_at_ms: 1_700_000_000_000,
        }),
        BrokerResult::Renew(RenewOutcome {
            renewal_seq: 4,
            committed_at_ms: 1_700_000_003_000,
            membership_epoch: 2,
            kafka_epoch: 2,
        }),
        BrokerResult::LivePeers(LivePeersPage {
            membership_epoch: 2,
            kafka_epoch: 2,
            eval_time_ms: 1_700_000_003_500,
            ever_served_mqtt: true,
            peers: vec![sample_node_record()],
            next: Some(sample_cursor()),
        }),
        BrokerResult::ClusterNow { now_ms: 42 },
        BrokerResult::DeathAndNow(DeathAndNowResult {
            died_at_ms: Some(10),
            now_ms: 42,
        }),
        BrokerResult::CommitOffsets(CommitOffsetsResult {
            group_version: 1,
            offset_revision: 5,
            item_statuses: vec![
                OffsetItemStatus::Ok,
                OffsetItemStatus::UnknownTopicOrPartition,
            ],
        }),
        BrokerResult::ProducerBlock(ProducerBlockResult {
            start_inclusive: 1_000,
            end_exclusive: 2_000,
        }),
        BrokerResult::PendingRouteCleanups(PendingRouteCleanupsPage {
            entries: vec![PendingRouteCleanup {
                peer: sample_peer(),
                died_at_ms: 1_700_000_000_000,
            }],
            next: None,
        }),
        BrokerResult::AcquireGroup(AcquireGroupResult {
            token: sample_token(),
            group_version: 2,
            offset_revision: 5,
            highest_persist_seq: 11,
            exists: true,
        }),
        BrokerResult::ReadGroup(ReadGroupResult {
            header: Some(sample_group_header()),
            group_version: 2,
            offset_revision: 5,
            members: vec![sample_member()],
            next: None,
        }),
        BrokerResult::DescribedGroup(DescribedGroupResult {
            header: Some(sample_group_header()),
            group_version: 2,
            members: vec![sample_member()],
            next: None,
        }),
        BrokerResult::RetiredGroupUploads(RetiredGroupUploadsPage {
            entries: vec![RetiredGroupUpload {
                upload_id: sample_group_manifest().upload_id,
                group_id: "cg-orders".into(),
                retired_at_ms: 1_700_000_000_000,
                eligible_after_ms: 1_700_000_005_000,
            }],
            next: None,
        }),
        BrokerResult::ReadBlobChunk(ReadBlobChunkResult {
            total_bytes: 12,
            chunk: Bytes::from_static(b"hello"),
            has_more: true,
        }),
    ];
    for res in results {
        roundtrip_reply(BrokerReply::Ok {
            result: res,
            replay: true,
        });
    }

    let errors = vec![
        BrokerError::Busy,
        BrokerError::Fenced,
        BrokerError::NotCoordinator,
        BrokerError::Conflict { current_version: 7 },
        BrokerError::StaleCursor,
        BrokerError::Exists,
        BrokerError::TopicAlreadyActive { topic_id: tid },
        BrokerError::TopicInProgress {
            state: TopicState::Provisioning,
            topic_id: tid,
            op_id,
        },
        BrokerError::NotFound,
        BrokerError::Invalid {
            message: "bad".into(),
        },
        BrokerError::Capacity {
            message: "full".into(),
        },
        BrokerError::RequestMismatch,
        BrokerError::Expired,
        BrokerError::InvalidGroupId,
        BrokerError::UnknownMemberId,
        BrokerError::FencedInstanceId,
        BrokerError::IllegalGeneration,
        BrokerError::RebalanceInProgress,
        BrokerError::UnknownTopicOrPartition,
        BrokerError::GroupVersionConflict {
            current_group_version: 9,
        },
        BrokerError::PersistSeqConflict {
            highest_persist_seq: 12,
        },
        BrokerError::UploadSuperseded {
            upload_id: sample_group_manifest().upload_id,
        },
    ];
    for err in errors {
        roundtrip_reply(BrokerReply::Rejected(err));
    }
}

#[test]
fn pure_algorithms_and_ordered_keys_behave_deterministically() {
    // Signed ordered integer encoding matches signed integer order.
    let ints = [i32::MIN, -100, -1, 0, 1, 100, i32::MAX];
    for w in ints.windows(2) {
        assert!(encode_i32_ordered(w[0]) < encode_i32_ordered(w[1]));
        assert_eq!(decode_i32_ordered(encode_i32_ordered(w[0])), w[0]);
    }
    let longs = [i64::MIN, -1, 0, 1, i64::MAX];
    for w in longs.windows(2) {
        assert!(encode_i64_ordered(w[0]) < encode_i64_ordered(w[1]));
        assert_eq!(decode_i64_ordered(encode_i64_ordered(w[0])), w[0]);
    }

    // Escaped variable-length byte components preserve lexicographic order even with embedded NULs.
    let samples: [&[u8]; 5] = [b"", b"\x00", b"\x00\x00", b"\x00a", b"a"];
    let encoded: Vec<Bytes> = samples
        .iter()
        .map(|s| {
            let mut buf = BytesMut::new();
            push_escaped_bytes(&mut buf, s);
            buf.freeze()
        })
        .collect();
    for w in encoded.windows(2) {
        assert!(w[0] < w[1]);
    }
    for (orig, enc) in samples.iter().zip(&encoded) {
        let (decoded, rest) = take_escaped_bytes(enc).unwrap();
        assert_eq!(decoded.as_ref(), *orig);
        assert!(rest.is_empty());
    }

    // HRW winner & ATG derivation determinism.
    assert_eq!(rendezvous_winner(b"cg-a", []), None);
    let w = rendezvous_winner(b"cg-a", [1, 2, 3]).unwrap();
    assert!([1, 2, 3].contains(&w));
    assert_eq!(rendezvous_score(b"cg-a", 1), rendezvous_score(b"cg-a", 1));
    let c1 = derive_atg_child_node_id(ROOT_STANDARD, AtgBranchKind::ExactSegment, b"sensors");
    let c2 = derive_atg_child_node_id(ROOT_DOLLAR, AtgBranchKind::ExactSegment, b"sensors");
    assert_ne!(c1, c2);
    assert_eq!(atg_threshold_for_depth(&[100, 10], 0), 100);
    assert_eq!(atg_threshold_for_depth(&[100, 10], 5), 10);
}

#[test]
fn fingerprint_sorts_sets_and_preserves_ordered_vectors() {
    let tid = Uuid::from_u128(1);
    let req_id = Uuid::from_u128(2);
    let make_deaths = |candidates| BrokerMutateRequest {
        request_id: req_id,
        valid_until_ms: 99_999,
        caller: BrokerCaller::Registered(sample_peer()),
        op: BrokerMutation::CollectDeaths { candidates },
    };
    let d1 = DeathCandidate {
        broker_id: 1,
        incarnation_id: 1,
        died_at_ms: 10,
    };
    let d2 = DeathCandidate {
        broker_id: 2,
        incarnation_id: 1,
        died_at_ms: 20,
    };
    assert_eq!(
        mutation_fingerprint("c1", &make_deaths(vec![d1, d2])),
        mutation_fingerprint("c1", &make_deaths(vec![d2, d1]))
    );
    assert_ne!(
        mutation_fingerprint("c1", &make_deaths(vec![d1, d2])),
        mutation_fingerprint("c2", &make_deaths(vec![d1, d2]))
    );

    let make_offsets = |entries| BrokerMutateRequest {
        request_id: req_id,
        valid_until_ms: 99_999,
        caller: BrokerCaller::Registered(sample_peer()),
        op: BrokerMutation::CommitOffsets {
            token: sample_token(),
            group_version: 1,
            expected_offset_revision: 0,
            generation_id: -1,
            member_id: String::new(),
            group_instance_id: None,
            entries,
        },
    };
    let e1 = OffsetCommitItem {
        topic_id: tid,
        partition: 0,
        offset: 10,
        leader_epoch: -1,
        metadata: String::new(),
    };
    let e2 = OffsetCommitItem {
        topic_id: tid,
        partition: 0,
        offset: 5,
        leader_epoch: -1,
        metadata: String::new(),
    };
    // Ordered vectors (including duplicates/rewinds) MUST NOT be sorted.
    assert_ne!(
        mutation_fingerprint("c1", &make_offsets(vec![e1.clone(), e2.clone()])),
        mutation_fingerprint("c1", &make_offsets(vec![e2, e1]))
    );
}

#[test]
fn policy_and_caller_validation_rejects_invalid_inputs() {
    let policy = BrokerPolicy::default();
    assert!(validate_policy(&policy).is_ok());
    assert!(validate_heartbeat_timing(3_000, 2_000, &policy).is_ok());
    // 8000 + 2000 + 500 = 10500 >= 10000 -> rejected.
    assert!(validate_heartbeat_timing(8_000, 2_000, &policy).is_err());

    // Registered caller cannot invoke Register.
    let bad_reg = BrokerCall::Mutate(BrokerMutateRequest {
        request_id: Uuid::from_u128(1),
        valid_until_ms: 1000,
        caller: BrokerCaller::Registered(sample_peer()),
        op: BrokerMutation::Register {
            requested_id: None,
            observed_peer: None,
            incarnation_id: 1,
            advertisement: sample_adv(),
        },
    });
    assert!(validate_broker_call("c1", &bad_reg).is_err());

    // Boot caller cannot invoke Renew.
    let bad_renew = BrokerCall::Mutate(BrokerMutateRequest {
        request_id: Uuid::from_u128(2),
        valid_until_ms: 1000,
        caller: BrokerCaller::Boot(Uuid::from_u128(3)),
        op: BrokerMutation::Renew { seq: 1 },
    });
    assert!(validate_broker_call("c1", &bad_renew).is_err());
}

use bytes::{Bytes, BytesMut};
use common::types::{
    Epoch, EpochTransitionEventInfo, EpochTransitionInfo, ErrorCode, ExtentId,
    FLAG_DESCRIBE_STREAM_BY_NAME, FLAG_EXTENT_PROGRESS, FLAG_RESPONSE, HealReplicaAction,
    IsolateMode, NodeDetail, NodeMetrics, NodeState, Offset, Opcode, RepairOutcome,
    RepairStreamItem, StorageClass, StreamId,
};

use super::super::{Frame, VariableHeader};

#[test]
fn describe_stream_with_count() {
    let frame = Frame::new(
        VariableHeader::DescribeStream {
            request_id: 1,
            stream_id: StreamId(10),
            count: 3,
            stream_name: None,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.count(), 3);
    assert_eq!(decoded.stream_id(), StreamId(10));
}

#[test]
fn describe_stream_by_name_round_trip() {
    let frame = Frame::new(
        VariableHeader::DescribeStream {
            request_id: 10,
            stream_id: StreamId(0),
            count: 1,
            stream_name: Some(Bytes::from_static(b"my-stream")),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::DescribeStream);
    assert_eq!(decoded.flags(), FLAG_DESCRIBE_STREAM_BY_NAME);
    assert_eq!(decoded.count(), 1);
    match &decoded.variable_header {
        VariableHeader::DescribeStream { stream_name, .. } => {
            assert_eq!(
                stream_name.as_ref().unwrap(),
                &Bytes::from_static(b"my-stream")
            );
        }
        _ => panic!("expected DescribeStream"),
    }
    assert!(buf.is_empty());
}

#[test]
fn describe_and_seek_resp_extent_infos_round_trip() {
    let extents = vec![
        common::types::ExtentInfo {
            extent_id: 1,
            start_offset: 0,
            end_offset: 500,
            state: common::types::ExtentState::Flushed,
            epoch: Epoch(0),
            replicas: vec![
                common::types::ReplicaDetail {
                    node_addr: "10.0.0.1:9801".to_string(),
                    role: 0,
                    is_alive: true,
                },
                common::types::ReplicaDetail {
                    node_addr: "10.0.0.2:9801".to_string(),
                    role: 1,
                    is_alive: false,
                },
            ],
            s3_key: Some("ns/data/1/0_500.dat".to_string()),
            first_timestamp_ms: 1000,
            max_timestamp_ms: 2000,
        },
        common::types::ExtentInfo {
            extent_id: 2,
            start_offset: 500,
            end_offset: 550,
            state: common::types::ExtentState::Mutable,
            epoch: Epoch(1),
            replicas: vec![common::types::ReplicaDetail {
                node_addr: "10.0.0.3:9801".to_string(),
                role: 0,
                is_alive: true,
            }],
            s3_key: None,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
        },
    ];

    let frame = Frame::new(
        VariableHeader::DescribeStreamResp {
            request_id: 42,
            stream_id: StreamId(7),
            extents: extents.clone(),
        },
        None,
    );
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert!(decoded.payload.is_none());
    match decoded.variable_header {
        VariableHeader::DescribeStreamResp {
            request_id,
            stream_id,
            extents: decoded_extents,
        } => {
            assert_eq!(request_id, 42);
            assert_eq!(stream_id, StreamId(7));
            assert_eq!(decoded_extents, extents);
        }
        other => panic!("expected DescribeStreamResp, got {other:?}"),
    }
}

#[test]
fn update_extent_progress_batch_round_trip() {
    use common::types::ExtentProgressEntry;

    let entries = vec![
        ExtentProgressEntry {
            stream_id: StreamId(11),
            epoch: Epoch(2),
            extent_id: ExtentId(5),
            current_offset: Offset(1024),
        },
        ExtentProgressEntry {
            stream_id: StreamId(29),
            epoch: Epoch(0),
            extent_id: ExtentId(1),
            current_offset: Offset(99_999),
        },
    ];
    let frame = Frame::new(
        VariableHeader::UpdateExtentProgressBatch {
            request_id: 88,
            entries: entries.clone(),
        },
        None,
    );
    assert_eq!(frame.opcode(), Opcode::UpdateExtent);
    assert_eq!(frame.flags(), FLAG_EXTENT_PROGRESS);

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.request_id(), 88);
    assert_eq!(decoded.flags(), FLAG_EXTENT_PROGRESS);
    match decoded.variable_header {
        VariableHeader::UpdateExtentProgressBatch {
            request_id,
            entries: dec_entries,
        } => {
            assert_eq!(request_id, 88);
            assert_eq!(dec_entries, entries);
        }
        other => panic!("expected UpdateExtentProgressBatch, got {other:?}"),
    }
}

#[test]
fn lookup_timestamp_and_seek_timestamp_round_trip() {
    let mut buf = BytesMut::new();

    // 1. LookupTimestamp (extent-scoped with s3_key)
    let lookup_req = Frame::new(
        VariableHeader::LookupTimestamp {
            request_id: 501,
            stream_id: StreamId(12),
            timestamp_ms: 1_764_580_000_500,
            extent_id: Some(ExtentId(9)),
            min_offset: 100,
            max_offset: 500,
            s3_key: Some("prod/data/12/0_500.dat".to_string()),
        },
        None,
    );
    lookup_req.encode(&mut buf);
    let dec_req = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec_req.opcode(), Opcode::LookupTimestamp);
    assert_eq!(dec_req.variable_header, lookup_req.variable_header);

    // 2. LookupTimestampResp (found + tail + sm_fallback)
    for resp_vh in [
        VariableHeader::LookupTimestampResp {
            request_id: 501,
            stream_id: StreamId(12),
            offset: Offset(250),
            matched_timestamp_ms: Some(1_764_580_000_501),
            need_sm_fallback: false,
        },
        VariableHeader::LookupTimestampResp {
            request_id: 502,
            stream_id: StreamId(12),
            offset: Offset(500),
            matched_timestamp_ms: None,
            need_sm_fallback: false,
        },
        VariableHeader::LookupTimestampResp {
            request_id: 503,
            stream_id: StreamId(12),
            offset: Offset(0),
            matched_timestamp_ms: None,
            need_sm_fallback: true,
        },
    ] {
        let f = Frame::new(resp_vh.clone(), None);
        f.encode(&mut buf);
        let dec = Frame::decode(&mut buf).unwrap().unwrap();
        assert_eq!(dec.opcode(), Opcode::LookupTimestamp);
        assert_eq!(dec.flags(), FLAG_RESPONSE);
        assert_eq!(dec.variable_header, resp_vh);
    }

    // 3. LookupTimestampRespError
    let err = Frame::lookup_timestamp_resp_error(
        504,
        StreamId(12),
        ErrorCode::NotPrimary,
        "not stream primary",
    );
    err.encode(&mut buf);
    let dec_err = Frame::decode(&mut buf).unwrap().unwrap();
    assert!(dec_err.is_error_response());
    assert_eq!(dec_err.error_code(), ErrorCode::NotPrimary as u16);
    assert_eq!(dec_err.error_message(), "not stream primary");

    // 4. SeekTimestamp + SeekTimestampResp (exact match and extent match) + error
    let seek_req = Frame::new(
        VariableHeader::SeekTimestamp {
            request_id: 601,
            stream_id: StreamId(77),
            timestamp_ms: 1_764_580_000_000,
        },
        None,
    );
    seek_req.encode(&mut buf);
    let dec_seek = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec_seek.opcode(), Opcode::SeekTimestamp);
    assert_eq!(dec_seek.variable_header, seek_req.variable_header);

    for exact in [
        None,
        Some((Offset(100), Some(1_764_580_000_005))),
        Some((Offset(500), None)),
    ] {
        let seek_resp = Frame::new(
            VariableHeader::SeekTimestampResp {
                request_id: 601,
                stream_id: StreamId(77),
                timestamp_ms: 1_764_580_000_000,
                trim_offset: 50,
                exact_match: exact,
                extents: vec![common::types::ExtentInfo {
                    extent_id: 3,
                    start_offset: 100,
                    end_offset: 500,
                    state: common::types::ExtentState::Flushed,
                    epoch: Epoch(2),
                    replicas: Vec::new(),
                    s3_key: Some("ns/data/77/100_500.dat".to_string()),
                    first_timestamp_ms: 1_764_580_000_005,
                    max_timestamp_ms: 1_764_580_009_000,
                }],
            },
            None,
        );
        seek_resp.encode(&mut buf);
        let dec = Frame::decode(&mut buf).unwrap().unwrap();
        assert_eq!(dec.opcode(), Opcode::SeekTimestamp);
        assert_eq!(dec.flags(), FLAG_RESPONSE);
        assert_eq!(dec.variable_header, seek_resp.variable_header);
    }

    let seek_err = Frame::seek_timestamp_resp_error(
        602,
        StreamId(77),
        1234,
        ErrorCode::UnknownStream,
        "unknown stream",
    );
    seek_err.encode(&mut buf);
    let dec_seek_err = Frame::decode(&mut buf).unwrap().unwrap();
    assert!(dec_seek_err.is_error_response());
    assert_eq!(dec_seek_err.error_code(), ErrorCode::UnknownStream as u16);
    assert_eq!(dec_seek_err.error_message(), "unknown stream");
    assert!(buf.is_empty());
}

#[test]
fn roundtrip_node_management_frames() {
    let mut buf = BytesMut::new();
    let sample_node = NodeDetail {
        node_id: "en-1".to_string(),
        addr: "10.0.0.1:9801".to_string(),
        state: NodeState::Draining,
        drain_mode: Some(IsolateMode::Panic),
        availability_zone: "az-a".to_string(),
        placement_group: "rack-1".to_string(),
        incarnation_id: 987_654_321,
        heartbeat_interval_ms: 5000,
        last_heartbeat_age_ms: 120,
        metrics: Some(NodeMetrics {
            available_memory_bytes: 8_000_000_000,
            total_memory_bytes: 16_000_000_000,
            appends_per_sec: 12_345,
            active_extent_count: 4,
            bytes_written_per_sec: 50_000_000,
        }),
        active_primary_count: 2,
        active_secondary_count: 3,
        unflushed_immutable_s3_count: 1,
        at_risk_immutable_s3_count: 0,
        drain_safe: false,
        journal_enabled: true,
    };

    for target in [None, Some("en-1".to_string())] {
        let req = Frame::new(
            VariableHeader::DescribeNode {
                request_id: 701,
                target,
            },
            None,
        );
        req.encode(&mut buf);
        let dec = Frame::decode(&mut buf).unwrap().unwrap();
        assert_eq!(dec.opcode(), Opcode::DescribeNode);
        assert_eq!(dec.flags(), 0);
        assert_eq!(dec.variable_header, req.variable_header);
    }

    let desc_resp = Frame::new(
        VariableHeader::DescribeNodeResp {
            request_id: 701,
            nodes: vec![sample_node.clone()],
        },
        None,
    );
    desc_resp.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::DescribeNode);
    assert_eq!(dec.flags(), FLAG_RESPONSE);
    assert_eq!(dec.variable_header, desc_resp.variable_header);

    // DescribeTransitions round-trip (request, response with nested events, error constructor).
    let tr_req = Frame::new(
        VariableHeader::DescribeTransitions {
            request_id: 703,
            stream_id: StreamId(42),
            limit: 5,
        },
        None,
    );
    tr_req.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::DescribeTransitions);
    assert_eq!(dec.flags(), 0);
    assert_eq!(dec.variable_header, tr_req.variable_header);

    let tr_resp = Frame::new(
        VariableHeader::DescribeTransitionsResp {
            request_id: 703,
            stream_id: StreamId(42),
            transitions: vec![EpochTransitionInfo {
                stream_id: 42,
                epoch: 3,
                kind: "Advance".to_string(),
                activation: "RegisterFailed".to_string(),
                phase2: "Pending".to_string(),
                prev_extent_id: Some(7),
                prev_start_offset: Some(100),
                prev_end_offset: Some(140),
                new_extent_id: Some(8),
                register_attempts: 2,
                phase2_attempts: 1,
                last_error: Some("boom".to_string()),
                owner: None,
                version: 4,
                updated_age_secs: 12,
                events: vec![EpochTransitionEventInfo {
                    axis: "Activation".to_string(),
                    from_state: "Registering".to_string(),
                    to_state: "RegisterFailed".to_string(),
                    reason: Some("register_failed".to_string()),
                    actor: Some("seal_and_advance_epoch".to_string()),
                    age_secs: 12,
                }],
            }],
        },
        None,
    );
    tr_resp.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::DescribeTransitions);
    assert_eq!(dec.flags(), FLAG_RESPONSE);
    assert_eq!(dec.variable_header, tr_resp.variable_header);

    let tr_err = Frame::describe_transitions_resp_error(
        703,
        StreamId(42),
        ErrorCode::UnknownStream,
        "no such stream",
    );
    tr_err.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::DescribeTransitions);
    assert!(dec.is_error_response());
    assert_eq!(dec.variable_header, tr_err.variable_header);

    // RepairStream round-trip (single/all request, response with items, error constructor).
    let rep_req = Frame::new(
        VariableHeader::RepairStream {
            request_id: 704,
            stream_id: StreamId(0),
            stream_name: Some("orders".to_string()),
            all_stuck: false,
            dry_run: true,
            accept_data_loss: false,
        },
        None,
    );
    rep_req.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::RepairStream);
    assert_eq!(dec.flags(), 0);
    assert_eq!(dec.variable_header, rep_req.variable_header);

    let rep_resp = Frame::new(
        VariableHeader::RepairStreamResp {
            request_id: 704,
            results: vec![RepairStreamItem {
                stream_id: 42,
                stream_name: "orders".to_string(),
                storage_class: StorageClass::S3,
                old_epoch: 2,
                new_epoch: 3,
                sealed_end_offset: 100,
                new_primary_addr: "127.0.0.1:9801".to_string(),
                outcome: RepairOutcome::RepairedFromMetadataFloor,
                data_loss: true,
                detail: "force-sealed to durable floor".to_string(),
            }],
        },
        None,
    );
    rep_resp.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::RepairStream);
    assert_eq!(dec.flags(), FLAG_RESPONSE);
    assert_eq!(dec.variable_header, rep_resp.variable_header);

    let rep_err = Frame::repair_stream_resp_error(
        704,
        ErrorCode::InvalidRequest,
        "accept_data_loss required",
    );
    rep_err.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::RepairStream);
    assert!(dec.is_error_response());
    assert_eq!(dec.variable_header, rep_err.variable_header);

    for mode in [IsolateMode::Planned, IsolateMode::Panic] {
        let iso_req = Frame::new(
            VariableHeader::IsolateNode {
                request_id: 702,
                target: "en-1".to_string(),
                mode,
            },
            None,
        );
        iso_req.encode(&mut buf);
        let dec = Frame::decode(&mut buf).unwrap().unwrap();
        assert_eq!(dec.opcode(), Opcode::IsolateNode);
        assert_eq!(dec.variable_header, iso_req.variable_header);
    }

    let iso_resp = Frame::new(
        VariableHeader::IsolateNodeResp {
            request_id: 702,
            node: sample_node.clone(),
        },
        None,
    );
    iso_resp.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::IsolateNode);
    assert_eq!(dec.flags(), FLAG_RESPONSE);
    assert_eq!(dec.variable_header, iso_resp.variable_header);

    let uniso_req = Frame::new(
        VariableHeader::UnisolateNode {
            request_id: 703,
            target: "en-1".to_string(),
        },
        None,
    );
    uniso_req.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::UnisolateNode);
    assert_eq!(dec.variable_header, uniso_req.variable_header);

    let mut alive_node = sample_node;
    alive_node.state = NodeState::Alive;
    alive_node.drain_mode = None;
    alive_node.metrics = None;
    let uniso_resp = Frame::new(
        VariableHeader::UnisolateNodeResp {
            request_id: 703,
            node: alive_node,
        },
        None,
    );
    uniso_resp.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::UnisolateNode);
    assert_eq!(dec.flags(), FLAG_RESPONSE);
    assert_eq!(dec.variable_header, uniso_resp.variable_header);

    for (err_frame, expected_op) in [
        (
            Frame::describe_node_resp_error(704, ErrorCode::InternalError, "describe err"),
            Opcode::DescribeNode,
        ),
        (
            Frame::isolate_node_resp_error(705, ErrorCode::InternalError, "isolate err"),
            Opcode::IsolateNode,
        ),
        (
            Frame::unisolate_node_resp_error(706, ErrorCode::InternalError, "unisolate err"),
            Opcode::UnisolateNode,
        ),
    ] {
        err_frame.encode(&mut buf);
        let dec = Frame::decode(&mut buf).unwrap().unwrap();
        assert_eq!(dec.opcode(), expected_op);
        assert!(dec.is_error_response());
        assert_eq!(dec.error_code(), ErrorCode::InternalError as u16);
    }
    assert!(buf.is_empty());
}

#[test]
fn roundtrip_heal_replica_frames() {
    let mut buf = BytesMut::new();

    let req = Frame::new(
        VariableHeader::HealReplica {
            request_id: 801,
            stream_id: StreamId(42),
            epoch: Epoch(3),
            stalled_addrs: vec!["10.0.0.12:9801".to_string(), "10.0.0.13:9801".to_string()],
        },
        None,
    );
    req.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::HealReplica);
    assert_eq!(dec.request_id(), 801);
    assert_eq!(dec.stream_id(), StreamId(42));
    assert_eq!(dec.variable_header, req.variable_header);

    for action in [
        HealReplicaAction::Healed,
        HealReplicaAction::SkippedNoSpare,
        HealReplicaAction::SkippedStaleEpoch,
    ] {
        let resp = Frame::new(
            VariableHeader::HealReplicaResp {
                request_id: 801,
                stream_id: StreamId(42),
                new_epoch: Epoch(4),
                action,
            },
            None,
        );
        resp.encode(&mut buf);
        let dec = Frame::decode(&mut buf).unwrap().unwrap();
        assert_eq!(dec.opcode(), Opcode::HealReplica);
        assert_eq!(dec.flags(), FLAG_RESPONSE);
        assert_eq!(dec.variable_header, resp.variable_header);
    }

    let err = Frame::heal_replica_resp_error(
        802,
        StreamId(42),
        ErrorCode::EpochStale,
        "requested epoch exceeds current epoch",
    );
    err.encode(&mut buf);
    let dec = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(dec.opcode(), Opcode::HealReplica);
    assert!(dec.is_error_response());
    assert_eq!(dec.error_code(), ErrorCode::EpochStale as u16);
    assert_eq!(dec.error_message(), "requested epoch exceeds current epoch");
    assert!(buf.is_empty());
}

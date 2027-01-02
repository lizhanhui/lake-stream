use bytes::{BufMut, Bytes, BytesMut};
use common::errors::StorageError;
use common::types::{
    Epoch, ErrorCode, ExtentId, FLAG_RESPONSE, HEADER_LEN, METADATA_LENGTH_FIELD_LEN, Offset,
    Opcode, PROTOCOL_VERSION, StreamId, TimestampType,
};

use super::super::{Frame, VariableHeader};
use super::{assert_length_field_framing, sample_append_frame};

#[test]
fn round_trip_encode_decode() {
    let frame = sample_append_frame();
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(frame.opcode(), decoded.opcode());
    assert_eq!(frame.request_id(), decoded.request_id());
    assert_eq!(frame.stream_id(), decoded.stream_id());
    assert_eq!(frame.epoch(), decoded.epoch());
    assert_eq!(frame.payload, decoded.payload);
    assert!(buf.is_empty());
}

#[test]
fn partial_frame_returns_none() {
    let frame = sample_append_frame();
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    // Truncate to only fixed header (no body).
    buf.truncate(HEADER_LEN);
    let mut partial = buf.clone();
    let result = Frame::decode(&mut partial).unwrap();
    assert!(result.is_none());
}

#[test]
fn insufficient_header_returns_none() {
    // Fewer than 4 bytes (incomplete frame_length prefix) -> Ok(None).
    let mut buf = BytesMut::from(&[0u8; 3][..]);
    let result = Frame::decode(&mut buf).unwrap();
    assert!(result.is_none());
}

#[test]
fn invalid_magic_returns_error() {
    // Valid outer lengths, but FlatBuffers identifier is not "LSTR".
    let mut buf = BytesMut::new();
    let bad_meta = b"\x00\x00\x00\x00BAD!\x00\x00\x00\x00";
    buf.put_u32((METADATA_LENGTH_FIELD_LEN + bad_meta.len()) as u32);
    buf.put_u32(bad_meta.len() as u32);
    buf.extend_from_slice(bad_meta);

    let result = Frame::decode(&mut buf);
    assert!(matches!(result, Err(StorageError::InvalidFrame { .. })));
}

#[test]
fn unknown_opcode_returns_error() {
    // Build a FrameMetadata FlatBuffer with Message::NONE (tag 0) / unknown message.
    let mut fbb = flatbuffers::FlatBufferBuilder::new();
    let meta = crate::fb::lake_stream::rpc::FrameMetadata::create(
        &mut fbb,
        &crate::fb::lake_stream::rpc::FrameMetadataArgs {
            version: PROTOCOL_VERSION,
            flags: 0,
            message_type: crate::fb::lake_stream::rpc::Message::NONE,
            message: None,
            error_message: None,
            writer_token: 0,
            topic_token: None,
            stream_spec: None,
        },
    );
    crate::fb::lake_stream::rpc::finish_frame_metadata_buffer(&mut fbb, meta);
    let fb_bytes = fbb.finished_data();

    let mut buf = BytesMut::new();
    buf.put_u32((METADATA_LENGTH_FIELD_LEN + fb_bytes.len()) as u32);
    buf.put_u32(fb_bytes.len() as u32);
    buf.extend_from_slice(fb_bytes);

    let result = Frame::decode(&mut buf);
    assert!(matches!(result, Err(StorageError::InvalidFrame { .. })));
}

#[test]
fn multiple_frames_in_buffer() {
    let f1 = sample_append_frame();
    let f2 = Frame::new(
        VariableHeader::QueryOffset {
            request_id: 99,
            stream_id: StreamId(200),
            require_active_primary: true,
        },
        None,
    );

    let mut buf = BytesMut::new();
    f1.encode(&mut buf);
    f2.encode(&mut buf);

    let d1 = Frame::decode(&mut buf).unwrap().unwrap();
    let d2 = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(f1.opcode(), d1.opcode());
    assert_eq!(f1.request_id(), d1.request_id());
    assert_eq!(f1.payload, d1.payload);
    assert_eq!(f2.opcode(), d2.opcode());
    assert_eq!(f2.request_id(), d2.request_id());
    assert_eq!(f2.stream_id(), d2.stream_id());
    assert!(buf.is_empty());
}

#[test]
fn heartbeat_frame_with_metrics() {
    let metrics = common::types::NodeMetrics {
        available_memory_bytes: 8_000_000_000,
        total_memory_bytes: 16_000_000_000,
        appends_per_sec: 12_345,
        active_extent_count: 42,
        bytes_written_per_sec: 50_000_000,
    };
    let arena = common::types::ArenaReport {
        limit: 12 * 1024 * 1024 * 1024,
        windows: 4 * 1024 * 1024 * 1024,
    };
    let frame = Frame::new(
        VariableHeader::Heartbeat {
            request_id: 7,
            node_id: "extent-node-1".to_string(),
            metrics,
            arena,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Heartbeat);
    assert_eq!(decoded.request_id(), 7);
    assert!(decoded.payload.is_none());
    match &decoded.variable_header {
        VariableHeader::Heartbeat {
            node_id,
            metrics: decoded_metrics,
            arena: decoded_arena,
            ..
        } => {
            assert_eq!(node_id, "extent-node-1");
            assert_eq!(*decoded_metrics, metrics);
            assert_eq!(*decoded_arena, arena);
        }
        other => panic!("expected Heartbeat, got {other:?}"),
    }
}

#[test]
fn disconnect_frame_round_trip() {
    let frame = Frame::new(
        VariableHeader::Disconnect {
            request_id: 11,
            node_id: "extent-node-1".to_string(),
        },
        None,
    );
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Disconnect);
    assert!(decoded.payload.is_none());
    match &decoded.variable_header {
        VariableHeader::Disconnect {
            request_id,
            node_id,
        } => {
            assert_eq!(*request_id, 11);
            assert_eq!(node_id, "extent-node-1");
        }
        other => panic!("expected Disconnect, got {other:?}"),
    }
}

#[test]
fn connect_ack_minimal() {
    let frame = Frame::new(VariableHeader::ConnectAck { request_id: 1 }, None);

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Connect);
    assert_eq!(decoded.request_id(), 1);
}

#[test]
fn watermark_no_request_id() {
    let frame = Frame::new(
        VariableHeader::Watermark {
            stream_id: StreamId(42),
            extent_id: ExtentId(7),
            epoch: Epoch(1),
            offset: Offset(100),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Watermark);
    assert_eq!(decoded.stream_id(), StreamId(42));
    assert_eq!(decoded.extent_id(), ExtentId(7));
    assert_eq!(decoded.offset(), Offset(100));
    assert_eq!(decoded.request_id(), 0); // not present on wire
}

#[test]
fn append_ack_round_trip() {
    let frame = Frame::new(
        VariableHeader::AppendAck {
            request_id: 10,
            stream_id: StreamId(1),
            epoch: Epoch(3),
            extent_id: ExtentId(2),
            offset: Offset(42),
            offset_span: 500,
            timestamp_ms: 1_764_580_000_123,
            trim_offset: 12,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.offset(), Offset(42));
    assert_eq!(decoded.offset_span(), 500);
    assert_eq!(decoded.trim_offset(), 12);
    assert_eq!(decoded.stream_id(), StreamId(1));
    assert_eq!(decoded.epoch(), Epoch(3));
    assert_eq!(decoded.extent_id(), ExtentId(2));
    assert!(matches!(
        decoded.variable_header,
        VariableHeader::AppendAck {
            offset_span: 500,
            timestamp_ms: 1_764_580_000_123,
            ..
        }
    ));
}

#[test]
fn read_with_count() {
    let frame = Frame::new(
        VariableHeader::Read {
            request_id: 5,
            stream_id: StreamId(10),
            extent_id: ExtentId(2),
            offset: Offset(50),
            max_entries: 20,
            max_offset: 1000,
            max_bytes: 65536,
            s3_key: None,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.count(), 20);
    assert_eq!(decoded.offset(), Offset(50));
    assert_eq!(decoded.s3_key(), None);
    assert!(matches!(
        decoded.variable_header,
        VariableHeader::Read {
            max_entries: 20,
            max_offset: 1000,
            max_bytes: 65536,
            ..
        }
    ));
}

#[test]
fn read_with_s3_key_round_trip() {
    let frame = Frame::new(
        VariableHeader::Read {
            request_id: 9,
            stream_id: StreamId(12),
            extent_id: ExtentId(3),
            offset: Offset(100),
            max_entries: 15,
            max_offset: 0,
            max_bytes: 0,
            s3_key: Some("prod/data/12/100_200.dat".to_string()),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.count(), 15);
    assert_eq!(decoded.offset(), Offset(100));
    assert_eq!(decoded.s3_key(), Some("prod/data/12/100_200.dat"));
}

#[test]
fn append_batch_and_forward_batch_round_trip() {
    let seqs = vec![
        common::types::EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        common::types::EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 1,
        },
        common::types::EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 2,
        },
    ];
    let batch_req = Frame::new(
        VariableHeader::AppendBatch {
            request_id: 77,
            stream_id: StreamId(5),
            epoch: Epoch(2),
            entry_count: 3,
            sequences: seqs.clone(),
        },
        Some(Bytes::from_static(
            b"\x00\x00\x00\x01a\x00\x00\x00\x01b\x00\x00\x00\x01c",
        )),
    );
    let mut buf = BytesMut::new();
    batch_req.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Append);
    assert_eq!(decoded.request_id(), 77);
    assert_eq!(decoded.stream_id(), StreamId(5));
    assert_eq!(decoded.epoch(), Epoch(2));
    assert_eq!(decoded.count(), 3);
    assert_eq!(
        decoded.payload.as_deref(),
        Some(&b"\x00\x00\x00\x01a\x00\x00\x00\x01b\x00\x00\x00\x01c"[..])
    );
    assert!(matches!(
        &decoded.variable_header,
        VariableHeader::AppendBatch { sequences, .. } if sequences == &seqs
    ));

    let batch_ack = Frame::new(
        VariableHeader::AppendBatchAck {
            request_id: 77,
            stream_id: StreamId(5),
            epoch: Epoch(2),
            extent_id: ExtentId(9),
            base_offset: Offset(100),
            entry_count: 3,
            offset_span: 511,
            timestamp_ms: 1_764_580_000_456,
            timestamp_type: TimestampType::CreateTime,
            trim_offset: 25,
        },
        None,
    );
    buf.clear();
    batch_ack.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Append);
    assert_eq!(decoded.request_id(), 77);
    assert_eq!(decoded.extent_id(), ExtentId(9));
    assert_eq!(decoded.offset(), Offset(100));
    assert_eq!(decoded.count(), 3);
    assert_eq!(decoded.offset_span(), 511);
    assert_eq!(decoded.trim_offset(), 25);
    assert!(matches!(
        decoded.variable_header,
        VariableHeader::AppendBatchAck {
            entry_count: 3,
            offset_span: 511,
            timestamp_ms: 1_764_580_000_456,
            trim_offset: 25,
            ..
        }
    ));

    let fwd_batch = Frame::new(
        VariableHeader::ForwardBatch {
            stream_id: StreamId(5),
            extent_id: ExtentId(9),
            epoch: Epoch(2),
            start_offset: Offset(100),
            start_byte_pos: 512,
            entry_count: 3,
            offset_span: 511,
            sequences: seqs.clone(),
        },
        Some(Bytes::from_static(
            b"\x00\x00\x00\x01a\x00\x00\x00\x01b\x00\x00\x00\x01c",
        )),
    );
    buf.clear();
    fwd_batch.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Forward);
    assert_eq!(decoded.stream_id(), StreamId(5));
    assert_eq!(decoded.extent_id(), ExtentId(9));
    assert_eq!(decoded.epoch(), Epoch(2));
    assert_eq!(decoded.offset(), Offset(100));
    assert_eq!(decoded.count(), 3);
    assert_eq!(decoded.offset_span(), 511);
    assert!(matches!(
        &decoded.variable_header,
        VariableHeader::ForwardBatch { sequences, .. } if sequences == &seqs
    ));

    // Also verify sequence ErrorCode + inline trim_offset on AppendAckError.
    let seq_err = Frame::append_ack_error_with_trim(
        88,
        StreamId(5),
        Epoch(2),
        ExtentId(9),
        ErrorCode::UnknownProducerId,
        42,
        "unknown pid",
    );
    buf.clear();
    seq_err.encode(&mut buf);
    let decoded_err = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(
        decoded_err.error_code(),
        ErrorCode::UnknownProducerId as u16
    );
    assert_eq!(decoded_err.trim_offset(), 42);
    assert_eq!(decoded_err.error_message(), "unknown pid");

    // Verify ErrorCode::ReplicationTimeout round-trip on AppendAckError.
    let timeout_err = Frame::append_ack_error(
        89,
        StreamId(5),
        Epoch(2),
        ExtentId(9),
        ErrorCode::ReplicationTimeout,
        "replication timeout",
    );
    buf.clear();
    timeout_err.encode(&mut buf);
    let decoded_timeout = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(
        decoded_timeout.error_code(),
        ErrorCode::ReplicationTimeout as u16
    );
    assert_eq!(decoded_timeout.error_message(), "replication timeout");
}

#[test]
fn seal_stream_manager_request_round_trip() {
    let frame = Frame::new(
        VariableHeader::SealStreamManagerRequest {
            request_id: 1,
            stream_id: StreamId(10),
            epoch: Epoch(5),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealStreamManager);
    assert_eq!(decoded.flags(), 0);
    assert_eq!(decoded.request_id(), 1);
    assert_eq!(decoded.stream_id(), StreamId(10));
    assert_eq!(decoded.epoch(), Epoch(5));
    assert!(!decoded.is_error_response());
    assert!(buf.is_empty());
}

#[test]
fn seal_stream_manager_resp_round_trip() {
    let addr = Bytes::from_static(b"127.0.0.1:9001");
    let frame = Frame::new(
        VariableHeader::SealStreamManagerResp {
            request_id: 2,
            stream_id: StreamId(10),
            offset: Offset(42),
            new_epoch: Epoch(6),
            primary_addr: addr.clone(),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealStreamManager);
    assert_eq!(decoded.flags(), FLAG_RESPONSE);
    assert_eq!(decoded.request_id(), 2);
    assert_eq!(decoded.stream_id(), StreamId(10));
    assert_eq!(decoded.offset(), Offset(42));
    assert_eq!(decoded.epoch(), Epoch(6));
    assert!(!decoded.is_error_response());
    match &decoded.variable_header {
        VariableHeader::SealStreamManagerResp {
            primary_addr,
            new_epoch,
            ..
        } => {
            assert_eq!(primary_addr, &addr);
            assert_eq!(*new_epoch, Epoch(6));
        }
        _ => panic!("expected SealStreamManagerResp"),
    }
    assert!(buf.is_empty());
}

#[test]
fn seal_stream_manager_resp_error_round_trip() {
    let frame = Frame::seal_stream_manager_resp_error(
        3,
        StreamId(10),
        ErrorCode::EpochSealed,
        "stream sealed",
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealStreamManager);
    assert!(decoded.is_error_response());
    assert_eq!(decoded.request_id(), 3);
    assert_eq!(decoded.stream_id(), StreamId(10));
    assert_eq!(decoded.error_code(), ErrorCode::EpochSealed as u16);
    assert_eq!(decoded.error_message(), "stream sealed");
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn seal_extent_node_request_round_trip() {
    let frame = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 4,
            stream_id: StreamId(20),
            epoch: Epoch(3),
            extent_id_from: ExtentId(7),
            start_offset: 100,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealExtentNode);
    assert_eq!(decoded.flags(), 0);
    assert_eq!(decoded.request_id(), 4);
    assert_eq!(decoded.stream_id(), StreamId(20));
    assert_eq!(decoded.epoch(), Epoch(3));
    assert_eq!(decoded.extent_id(), ExtentId(7));
    assert!(!decoded.is_error_response());
    match &decoded.variable_header {
        VariableHeader::SealExtentNodePrepare {
            extent_id_from,
            start_offset,
            ..
        } => {
            assert_eq!(*extent_id_from, ExtentId(7));
            assert_eq!(*start_offset, 100);
        }
        _ => panic!("expected SealExtentNodePrepare"),
    }
    assert!(buf.is_empty());
}

#[test]
fn seal_extent_node_resp_round_trip() {
    let preds = vec![common::types::ExtentSummary {
        extent_id: ExtentId(7),
        start_offset: 0,
        end_offset: 100,
        state: common::types::ExtentState::Immutable,
        first_timestamp_ms: 1_000,
        max_timestamp_ms: 2_000,
    }];
    let frame = Frame::new(
        VariableHeader::SealExtentNodeResp {
            request_id: 5,
            stream_id: StreamId(20),
            epoch: Epoch(4),
            extent_id: ExtentId(8),
            start_offset: 100,
            end_offset: 500,
            predecessors: preds.clone(),
            first_timestamp_ms: 2_001,
            max_timestamp_ms: 3_000,
            producer_state: Some(Bytes::from_static(b"LSPS-snap")),
            recovered_from_journal: true,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealExtentNode);
    assert_eq!(decoded.flags(), FLAG_RESPONSE);
    assert_eq!(decoded.request_id(), 5);
    assert_eq!(decoded.stream_id(), StreamId(20));
    assert_eq!(decoded.epoch(), Epoch(4));
    assert_eq!(decoded.extent_id(), ExtentId(8));
    assert!(!decoded.is_error_response());
    match &decoded.variable_header {
        VariableHeader::SealExtentNodeResp {
            start_offset,
            end_offset,
            predecessors,
            first_timestamp_ms,
            max_timestamp_ms,
            ..
        } => {
            assert_eq!(*start_offset, 100);
            assert_eq!(*end_offset, 500);
            assert_eq!(*predecessors, preds);
            assert_eq!(*first_timestamp_ms, 2_001);
            assert_eq!(*max_timestamp_ms, 3_000);
        }
        _ => panic!("expected SealExtentNodeResp"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn seal_extent_node_resp_error_round_trip() {
    let frame =
        Frame::seal_extent_node_resp_error(6, StreamId(20), ErrorCode::EpochSealed, "node error");

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealExtentNode);
    assert!(decoded.is_error_response());
    assert_eq!(decoded.request_id(), 6);
    assert_eq!(decoded.stream_id(), StreamId(20));
    assert_eq!(decoded.error_code(), ErrorCode::EpochSealed as u16);
    assert_eq!(decoded.error_message(), "node error");
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn append_ack_error_frame() {
    let frame = Frame::append_ack_error(
        42,
        StreamId(9),
        Epoch(3),
        ExtentId(7),
        ErrorCode::EpochSealed,
        "extent sealed",
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Append);
    assert!(decoded.is_error_response());
    assert_eq!(decoded.request_id(), 42);
    assert_eq!(decoded.stream_id(), StreamId(9));
    assert_eq!(decoded.epoch(), Epoch(3));
    assert_eq!(decoded.error_code(), ErrorCode::EpochSealed as u16);
    assert_eq!(decoded.extent_id(), ExtentId(7));
    assert_eq!(decoded.error_message(), "extent sealed");
    assert!(decoded.payload.is_none());
}

#[test]
fn read_resp_with_count() {
    let frame = Frame::new(
        VariableHeader::ReadResp {
            request_id: 3,
            stream_id: StreamId(1),
            base_offset: Offset(0),
            entry_count: 5,
            high_watermark: Offset(42),
            extent_sealed: false,
            is_active_primary: true,
        },
        Some(Bytes::from_static(b"messages")),
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.count(), 5);
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"messages")));
    match decoded.variable_header {
        VariableHeader::ReadResp { high_watermark, .. } => {
            assert_eq!(high_watermark, Offset(42));
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }
}

#[test]
fn typed_error_codes_round_trip() {
    let cases = [
        (ErrorCode::InvalidRequest, "invalid request"),
        (ErrorCode::PayloadTooLarge, "payload too large"),
        (ErrorCode::ResourceExhausted, "memory budget exceeded"),
        (ErrorCode::NodeShuttingDown, "node shutting down"),
        (ErrorCode::UnknownNode, "node not found"),
        (
            ErrorCode::SealRequired,
            "backpressure failover seal required",
        ),
        (
            ErrorCode::StreamAlreadyExists,
            "stream already exists: atg/1234",
        ),
    ];
    for (idx, (code, msg)) in cases.into_iter().enumerate() {
        let frame = Frame::append_ack_error(
            100 + idx as u32,
            StreamId(7),
            Epoch(2),
            ExtentId(3),
            code,
            msg,
        );
        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        let decoded = Frame::decode(&mut buf).unwrap().unwrap();
        assert!(decoded.is_error_response());
        assert_eq!(decoded.error_code(), code as u16);
        assert_eq!(decoded.error_message(), msg);
    }
}

#[test]
fn append_wire_budget_covers_packed_replication_metadata() {
    use common::types::{
        EntrySequence, FRAME_LENGTH_FIELD_LEN, MAX_FRAME_BODY_LEN, max_framed_append_bytes,
    };
    for count in [1, 64, 1024] {
        let sequences = vec![
            EntrySequence {
                producer_id: 1,
                producer_epoch: 2,
                base_sequence: 3
            };
            count
        ];
        for header in [
            VariableHeader::AppendBatch {
                request_id: 1,
                stream_id: StreamId(2),
                epoch: Epoch(3),
                entry_count: count as u32,
                sequences: sequences.clone(),
            },
            VariableHeader::ForwardBatch {
                stream_id: StreamId(2),
                extent_id: ExtentId(4),
                epoch: Epoch(3),
                start_offset: Offset(5),
                start_byte_pos: 6,
                entry_count: count as u32,
                offset_span: count as u32,
                sequences,
            },
        ] {
            let mut buf = BytesMut::new();
            Frame::new(header, None).encode_header(&mut buf).unwrap();
            assert!(
                buf.len() - FRAME_LENGTH_FIELD_LEN + max_framed_append_bytes(count)
                    <= MAX_FRAME_BODY_LEN
            );
        }
    }
}

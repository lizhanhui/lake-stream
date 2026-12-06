use super::*;
use bytes::{BufMut, BytesMut};
use common::errors::StorageError;
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, FLAG_DESCRIBE_STREAM_BY_NAME, FLAG_RESPONSE,
    FLAG_SEAL_COMMIT, FLAG_SYSTEM_TICK, FRAME_LENGTH_FIELD_LEN, HEADER_LEN,
    METADATA_LENGTH_FIELD_LEN, Offset, Opcode, PROTOCOL_VERSION, StorageClass, StreamConfig,
    StreamId, TimestampType,
};

/// Assert the length-field FlatBuffers framing invariant:
/// `[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`
fn assert_length_field_framing(buf: &[u8], expected_bulk: &[u8]) {
    assert!(buf.len() >= HEADER_LEN);
    let frame_len = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    let meta_len = u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]) as usize;
    assert_eq!(buf.len(), FRAME_LENGTH_FIELD_LEN + frame_len);
    assert_eq!(
        frame_len,
        METADATA_LENGTH_FIELD_LEN + meta_len + expected_bulk.len()
    );
    assert!(meta_len >= 8);
    // FlatBuffers file identifier "LSTR" sits at offset 4..8 inside the metadata buffer.
    assert_eq!(&buf[HEADER_LEN + 4..HEADER_LEN + 8], b"LSTR");
    // Raw binary bulk payload sits untouched at the exact tail.
    assert_eq!(&buf[HEADER_LEN + meta_len..], expected_bulk);
}

fn sample_append_frame() -> Frame {
    Frame::new(
        VariableHeader::Append {
            request_id: 42,
            stream_id: StreamId(100),
            epoch: Epoch(0),
            offset_span: 1,
            timestamp_ms: 0,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"hello world")),
    )
}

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
    let frame = Frame::new(
        VariableHeader::Heartbeat {
            request_id: 7,
            node_id: "extent-node-1".to_string(),
            metrics,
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
            ..
        } => {
            assert_eq!(node_id, "extent-node-1");
            assert_eq!(*decoded_metrics, metrics);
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
        ErrorCode::ExtentSealed,
        "stream sealed",
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealStreamManager);
    assert!(decoded.is_error_response());
    assert_eq!(decoded.request_id(), 3);
    assert_eq!(decoded.stream_id(), StreamId(10));
    assert_eq!(decoded.error_code(), ErrorCode::ExtentSealed as u16);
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
        state: common::types::ExtentState::Sealed,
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
        Frame::seal_extent_node_resp_error(6, StreamId(20), ErrorCode::ExtentSealed, "node error");

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealExtentNode);
    assert!(decoded.is_error_response());
    assert_eq!(decoded.request_id(), 6);
    assert_eq!(decoded.stream_id(), StreamId(20));
    assert_eq!(decoded.error_code(), ErrorCode::ExtentSealed as u16);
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
        ErrorCode::ExtentSealed,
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
    assert_eq!(decoded.error_code(), ErrorCode::ExtentSealed as u16);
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
fn create_stream_round_trip() {
    let frame = Frame::new(
        VariableHeader::CreateStream {
            request_id: 5,
            stream_name: Bytes::from_static(b"my-stream"),
            replication_factor: 3,
            storage_class: StorageClass::S3,
            timestamp_type: TimestampType::CreateTime,
            policy: ExtentPolicy {
                cache: 4,
                min_capacity: 8_388_608,
                max_capacity: 268_435_456,
                scale_factor: 8,
                enable_extent_pool: true,
            },
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::CreateStream);
    assert_eq!(decoded.request_id(), 5);
    match &decoded.variable_header {
        VariableHeader::CreateStream {
            stream_name,
            replication_factor,
            policy,
            ..
        } => {
            assert_eq!(stream_name, &Bytes::from_static(b"my-stream"));
            assert_eq!(*replication_factor, 3);
            assert_eq!(policy.min_capacity, 8_388_608);
            assert_eq!(policy.max_capacity, 268_435_456);
            assert_eq!(policy.cache, 4);
            assert_eq!(policy.scale_factor, 8);
            assert!(policy.enable_extent_pool);
        }
        _ => panic!("expected CreateStream"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn create_stream_resp_round_trip() {
    let frame = Frame::new(
        VariableHeader::CreateStreamResp {
            request_id: 5,
            stream_id: StreamId(42),
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            primary_addr: Bytes::from_static(b"127.0.0.1:9000"),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::CreateStream);
    assert_eq!(decoded.request_id(), 5);
    assert_eq!(decoded.stream_id(), StreamId(42));
    assert_eq!(decoded.extent_id(), ExtentId(1));
    match &decoded.variable_header {
        VariableHeader::CreateStreamResp { primary_addr, .. } => {
            assert_eq!(primary_addr, &Bytes::from_static(b"127.0.0.1:9000"));
        }
        _ => panic!("expected CreateStreamResp"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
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
fn seal_extent_node_commit_round_trip() {
    let frame = Frame::new(
        VariableHeader::SealExtentNodeCommit {
            request_id: 77,
            stream_id: StreamId(7),
            extent_id: ExtentId(3),
            epoch: Epoch(2),
            start_offset: 100,
            end_offset: 500,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::SealExtentNode);
    assert_eq!(decoded.flags(), FLAG_SEAL_COMMIT);
    assert_eq!(decoded.request_id(), 77);
    match &decoded.variable_header {
        VariableHeader::SealExtentNodeCommit {
            request_id,
            stream_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
        } => {
            assert_eq!(*request_id, 77);
            assert_eq!(*stream_id, StreamId(7));
            assert_eq!(*extent_id, ExtentId(3));
            assert_eq!(*epoch, Epoch(2));
            assert_eq!(*start_offset, 100);
            assert_eq!(*end_offset, 500);
        }
        _ => panic!("expected SealExtentNodeCommit"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn flush_extent_round_trip() {
    let frame = Frame::new(
        VariableHeader::FlushExtent {
            request_id: 88,
            stream_id: StreamId(12),
            extent_id: ExtentId(5),
            epoch: Epoch(3),
            start_offset: 0,
            end_offset: 1000,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::FlushExtent);
    assert_eq!(decoded.flags(), 0x00);
    assert_eq!(decoded.request_id(), 88);
    match &decoded.variable_header {
        VariableHeader::FlushExtent {
            request_id,
            stream_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
        } => {
            assert_eq!(*request_id, 88);
            assert_eq!(*stream_id, StreamId(12));
            assert_eq!(*extent_id, ExtentId(5));
            assert_eq!(*epoch, Epoch(3));
            assert_eq!(*start_offset, 0);
            assert_eq!(*end_offset, 1000);
        }
        _ => panic!("expected FlushExtent"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn connect_with_topology_round_trip() {
    let frame = Frame::new(
        VariableHeader::Connect {
            request_id: 7,
            node_id: "en-az1-pg2".to_string(),
            addr: "10.0.1.5:9801".to_string(),
            heartbeat_interval_ms: 3000,
            availability_zone: "ap-guangzhou-3".to_string(),
            placement_group: "pg-rack-2".to_string(),
            incarnation_id: 0xDEAD_BEEF_CAFE_0001,
        },
        None,
    );
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Connect);
    match &decoded.variable_header {
        VariableHeader::Connect {
            request_id,
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
        } => {
            assert_eq!(*request_id, 7);
            assert_eq!(*incarnation_id, 0xDEAD_BEEF_CAFE_0001);
            assert_eq!(node_id, "en-az1-pg2");
            assert_eq!(addr, "10.0.1.5:9801");
            assert_eq!(*heartbeat_interval_ms, 3000);
            assert_eq!(availability_zone, "ap-guangzhou-3");
            assert_eq!(placement_group, "pg-rack-2");
        }
        other => panic!("expected Connect, got {other:?}"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn update_extent_flushed_round_trip() {
    let frame = Frame::new(
        VariableHeader::UpdateExtentFlushed {
            request_id: 77,
            stream_id: StreamId(91),
            epoch: Epoch(5),
            extent_id: ExtentId(17),
            start_offset: Offset(1_234),
            end_offset: Offset(9_999),
            s3_key: None,
            first_timestamp_ms: 10_000,
            max_timestamp_ms: 20_000,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::UpdateExtent);
    assert_eq!(decoded.flags(), 0x02); // FLAG_EXTENT_FLUSHED
    assert_eq!(decoded.request_id(), 77);
    match &decoded.variable_header {
        VariableHeader::UpdateExtentFlushed {
            request_id,
            stream_id,
            epoch,
            extent_id,
            start_offset,
            end_offset,
            s3_key,
            first_timestamp_ms,
            max_timestamp_ms,
        } => {
            assert_eq!(*request_id, 77);
            assert_eq!(*stream_id, StreamId(91));
            assert_eq!(*epoch, Epoch(5));
            assert_eq!(*extent_id, ExtentId(17));
            assert_eq!(*start_offset, Offset(1_234));
            assert_eq!(*end_offset, Offset(9_999));
            assert_eq!(*s3_key, None);
            assert_eq!(*first_timestamp_ms, 10_000);
            assert_eq!(*max_timestamp_ms, 20_000);
        }
        _ => panic!("expected UpdateExtentFlushed"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn update_extent_sealed_ack_error_and_forward_flushed_round_trip() {
    let sealed = Frame::new(
        VariableHeader::UpdateExtentSealed {
            request_id: 101,
            stream_id: StreamId(42),
            epoch: Epoch(3),
            sealed_extent_id: ExtentId(5),
            start_offset: Offset(100),
            end_offset: Offset(500),
            new_extent_id: ExtentId(6),
            new_extent_capacity: 16 * 1024 * 1024,
            first_timestamp_ms: 5_000,
            max_timestamp_ms: 9_000,
            producer_state: Some(Bytes::from_static(b"LSPS-sealed")),
        },
        None,
    );
    let mut buf = BytesMut::new();
    sealed.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::UpdateExtent);
    assert_eq!(decoded.flags(), common::types::FLAG_EXTENT_SEALED);
    assert_eq!(decoded.request_id(), 101);
    assert_eq!(decoded.extent_id(), ExtentId(5));
    match decoded.variable_header {
        VariableHeader::UpdateExtentSealed {
            request_id,
            stream_id,
            epoch,
            sealed_extent_id,
            start_offset,
            end_offset,
            new_extent_id,
            new_extent_capacity,
            first_timestamp_ms,
            max_timestamp_ms,
            producer_state,
        } => {
            assert_eq!(producer_state, Some(Bytes::from_static(b"LSPS-sealed")));
            assert_eq!(request_id, 101);
            assert_eq!(stream_id, StreamId(42));
            assert_eq!(epoch, Epoch(3));
            assert_eq!(sealed_extent_id, ExtentId(5));
            assert_eq!(start_offset, Offset(100));
            assert_eq!(end_offset, Offset(500));
            assert_eq!(new_extent_id, ExtentId(6));
            assert_eq!(new_extent_capacity, 16 * 1024 * 1024);
            assert_eq!(first_timestamp_ms, 5_000);
            assert_eq!(max_timestamp_ms, 9_000);
        }
        other => panic!("expected UpdateExtentSealed, got {other:?}"),
    }

    let ack = Frame::new(
        VariableHeader::UpdateExtentAck {
            request_id: 101,
            stream_id: StreamId(42),
            extent_id: ExtentId(5),
            epoch_active: true,
        },
        None,
    );
    ack.encode(&mut buf);
    let decoded_ack = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded_ack.opcode(), Opcode::UpdateExtent);
    assert_eq!(decoded_ack.flags(), FLAG_RESPONSE);
    assert!(!decoded_ack.is_error_response());
    assert_eq!(decoded_ack.request_id(), 101);
    assert!(matches!(
        decoded_ack.variable_header,
        VariableHeader::UpdateExtentAck {
            request_id: 101,
            stream_id: StreamId(42),
            extent_id: ExtentId(5),
            epoch_active: true,
        }
    ));

    let err_frame =
        Frame::update_extent_error(102, StreamId(42), ErrorCode::EpochStale, "stale epoch");
    err_frame.encode(&mut buf);
    let decoded_err = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded_err.opcode(), Opcode::UpdateExtent);
    assert!(decoded_err.is_error_response());
    assert_eq!(decoded_err.request_id(), 102);
    assert_eq!(decoded_err.error_code(), ErrorCode::EpochStale as u16);
    assert_eq!(decoded_err.error_message(), "stale epoch");

    let ff = Frame::new(
        VariableHeader::ForwardFlushed {
            request_id: 201,
            stream_id: StreamId(42),
            extent_id: ExtentId(5),
            epoch: Epoch(3),
        },
        None,
    );
    ff.encode(&mut buf);
    let decoded_ff = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded_ff.opcode(), Opcode::Forward);
    assert_eq!(decoded_ff.flags(), common::types::FLAG_FORWARD_FLUSHED);
    assert_eq!(decoded_ff.request_id(), 201);

    let ff_ack = Frame::new(
        VariableHeader::ForwardFlushedAck {
            request_id: 201,
            stream_id: StreamId(42),
            extent_id: ExtentId(5),
        },
        None,
    );
    ff_ack.encode(&mut buf);
    let decoded_ff_ack = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded_ff_ack.opcode(), Opcode::Forward);
    assert_eq!(
        decoded_ff_ack.flags(),
        common::types::FLAG_FORWARD_FLUSHED_ACK
    );
    assert!(!decoded_ff_ack.is_error_response());
    assert_eq!(decoded_ff_ack.request_id(), 201);
    assert!(buf.is_empty());
}

#[test]
fn register_extent_round_trip() {
    let frame = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 9,
            extent_id: ExtentId(7),
            role: 0,
            start_offset: Offset(1_000),
            config: StreamConfig {
                stream_id: StreamId(42),
                replication_factor: 2,
                epoch: Epoch(3),
                storage_class: StorageClass::S3,
                timestamp_type: TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 8 * 1024 * 1024,
                    max_capacity: 256 * 1024 * 1024,
                    scale_factor: 2,
                    enable_extent_pool: true,
                },
            },
            replica_addrs: vec!["127.0.0.1:9802".to_string()],
            timestamp_floor_ms: 1_764_580_000_000,
            trim_offset: 500,
            producer_state: Some(Bytes::from_static(b"LSPS-reg")),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::RegisterExtent);
    assert!(decoded.payload.is_none());
    match &decoded.variable_header {
        VariableHeader::RegisterExtent {
            request_id,
            extent_id,
            role,
            start_offset,
            config,
            replica_addrs,
            timestamp_floor_ms,
            trim_offset,
            producer_state,
        } => {
            assert_eq!(producer_state.as_deref(), Some(&b"LSPS-reg"[..]));
            assert_eq!(*request_id, 9);
            assert_eq!(*extent_id, ExtentId(7));
            assert_eq!(*role, 0);
            assert_eq!(*start_offset, Offset(1_000));
            assert_eq!(config.stream_id, StreamId(42));
            assert_eq!(config.replication_factor, 2);
            assert_eq!(config.epoch, Epoch(3));
            assert_eq!(replica_addrs, &vec!["127.0.0.1:9802".to_string()]);
            assert_eq!(*timestamp_floor_ms, 1_764_580_000_000);
            assert_eq!(*trim_offset, 500);
        }
        _ => panic!("expected RegisterExtent"),
    }
    assert!(buf.is_empty());
}

#[test]
fn decode_rejects_oversized_remaining_length_without_allocating() {
    let mut buf = BytesMut::new();
    // Declare frame_length > MAX_FRAME_BODY_LEN.
    buf.put_u32((crate::frame::MAX_FRAME_BODY_LEN as u32) + 1);

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn decode_rejects_truncated_body_without_panicking() {
    // Valid frame_length, but metadata_length points past the end of the frame.
    let mut buf = BytesMut::new();
    buf.put_u32(8); // frame_length = 4 (meta_len field) + 4 bytes
    buf.put_u32(100); // metadata_length = 100 (> 4 available)
    buf.put_u32(0x12345678);

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn decode_rejects_invalid_response_and_error_flag_combo() {
    use common::types::FLAG_RESPONSE_ERROR;

    let mut fbb = flatbuffers::FlatBufferBuilder::new();
    let hb = crate::fb::lake_stream::rpc::HeartbeatAck::create(
        &mut fbb,
        &crate::fb::lake_stream::rpc::HeartbeatAckArgs { request_id: 7 },
    );
    let meta = crate::fb::lake_stream::rpc::FrameMetadata::create(
        &mut fbb,
        &crate::fb::lake_stream::rpc::FrameMetadataArgs {
            version: PROTOCOL_VERSION,
            flags: FLAG_RESPONSE | FLAG_RESPONSE_ERROR,
            message_type: crate::fb::lake_stream::rpc::Message::HeartbeatAck,
            message: Some(hb.as_union_value()),
            error_message: None,
        },
    );
    crate::fb::lake_stream::rpc::finish_frame_metadata_buffer(&mut fbb, meta);
    let fb_bytes = fbb.finished_data();

    let mut buf = BytesMut::new();
    buf.put_u32((METADATA_LENGTH_FIELD_LEN + fb_bytes.len()) as u32);
    buf.put_u32(fb_bytes.len() as u32);
    buf.extend_from_slice(fb_bytes);

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn heartbeat_ack_uses_response_flag_and_no_payload() {
    let frame = Frame::new(VariableHeader::HeartbeatAck { request_id: 55 }, None);
    assert_eq!(frame.flags(), FLAG_RESPONSE);

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.flags(), FLAG_RESPONSE);
    assert!(matches!(
        decoded.variable_header,
        VariableHeader::HeartbeatAck { request_id: 55 }
    ));
    assert!(decoded.payload.is_none());
}

#[test]
fn length_field_framing_preserves_raw_binary_bulk_payload_and_system_tick() {
    let raw_binary = Bytes::from_static(&[0x00, 0xFF, 0xFE, 0x01, 0x80, 0x7F]);
    let append = Frame::new(
        VariableHeader::Append {
            request_id: 7,
            stream_id: StreamId(11),
            epoch: Epoch(2),
            offset_span: 10,
            timestamp_ms: 1_764_580_000_789,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(raw_binary.clone()),
    );
    let mut buf = BytesMut::new();
    append.encode(&mut buf);
    assert_length_field_framing(&buf, &raw_binary);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.payload, Some(raw_binary));

    // Verify FLAG_SYSTEM_TICK survives FlatBuffers round-trip.
    let tick = Frame::system_tick(StreamId(11), Epoch(2));
    tick.encode(&mut buf);
    let decoded_tick = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded_tick.flags(), FLAG_SYSTEM_TICK);
    assert_eq!(decoded_tick.stream_id(), StreamId(11));
    assert_eq!(decoded_tick.epoch(), Epoch(2));
}

#[test]
fn flags_ignore_caller_injected_invalid_bits() {
    use common::types::{FLAG_RESPONSE, FLAG_RESPONSE_ERROR};

    let mut frame = Frame::new(VariableHeader::ConnectAck { request_id: 1 }, None);
    // Caller attempts to inject FLAG_RESPONSE_ERROR onto a success variant.
    frame.header.flags = FLAG_RESPONSE_ERROR;
    assert_eq!(frame.flags(), FLAG_RESPONSE);
    assert!(!frame.is_error_response());
}

#[test]
fn try_encode_rejects_invalid_utf8_stream_name() {
    use common::errors::StorageError;

    let bad_utf8 = Bytes::from_static(&[0xFF, 0xFE, 0xFD]);
    let frame = Frame::new(
        VariableHeader::CreateStream {
            request_id: 1,
            stream_name: bad_utf8,
            replication_factor: 1,
            storage_class: StorageClass::S3,
            timestamp_type: TimestampType::LogAppendTime,
            policy: ExtentPolicy::default(),
        },
        None,
    );
    let mut buf = BytesMut::new();
    let err = frame.try_encode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn update_extent_flushed_with_s3_key_round_trip() {
    let key = "prod/data/91/1234_9999.dat".to_string();
    let frame = Frame::new(
        VariableHeader::UpdateExtentFlushed {
            request_id: 88,
            stream_id: StreamId(91),
            epoch: Epoch(5),
            extent_id: ExtentId(17),
            start_offset: Offset(1_234),
            end_offset: Offset(9_999),
            s3_key: Some(key.clone()),
            first_timestamp_ms: 111,
            max_timestamp_ms: 222,
        },
        None,
    );
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert!(decoded.payload.is_none());
    match &decoded.variable_header {
        VariableHeader::UpdateExtentFlushed {
            s3_key,
            first_timestamp_ms,
            max_timestamp_ms,
            ..
        } => {
            assert_eq!(s3_key.as_deref(), Some(key.as_str()));
            assert_eq!(*first_timestamp_ms, 111);
            assert_eq!(*max_timestamp_ms, 222);
        }
        other => panic!("expected UpdateExtentFlushed, got {other:?}"),
    }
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
            state: common::types::ExtentState::Active,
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
    use common::types::{IsolateNodeResult, NodeDetail, NodeMetrics, NodeState};

    let mut buf = BytesMut::new();
    let sample_node = NodeDetail {
        node_id: "en-1".to_string(),
        addr: "10.0.0.1:9801".to_string(),
        state: NodeState::Draining,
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
        unflushed_sealed_s3_count: 1,
        at_risk_sealed_s3_count: 0,
        drain_safe: false,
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

    for mode in [
        common::types::IsolateMode::Planned,
        common::types::IsolateMode::Panic,
    ] {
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
            result: IsolateNodeResult {
                node_id: "en-1".to_string(),
                addr: "10.0.0.1:9801".to_string(),
                state: NodeState::Draining,
                streams_sealed: 5,
                streams_failed: 0,
                streams_skipped: 1,
                streams_degraded: 2,
                streams_sealed_only: 1,
                remaining_active_extents: 0,
                unflushed_sealed_s3_extents: 2,
                at_risk_sealed_s3_extents: 1,
                drain_safe: false,
            },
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
        common::types::HealReplicaAction::Healed,
        common::types::HealReplicaAction::SkippedNoSpare,
        common::types::HealReplicaAction::SkippedStaleEpoch,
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

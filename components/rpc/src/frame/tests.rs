use super::*;
use bytes::{BufMut, BytesMut};
use common::errors::StorageError;
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, FLAG_DESCRIBE_STREAM_BY_NAME, FLAG_RESPONSE,
    FLAG_SEAL_COMMIT, HEADER_LEN, MAGIC, Offset, Opcode, PROTOCOL_VERSION, StorageClass,
    StreamConfig, StreamId,
};

fn sample_append_frame() -> Frame {
    Frame::new(
        VariableHeader::Append {
            request_id: 42,
            stream_id: StreamId(100),
            epoch: Epoch(0),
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
    let mut buf = BytesMut::from(&[0u8; 4][..]);
    let result = Frame::decode(&mut buf).unwrap();
    assert!(result.is_none());
}

#[test]
fn invalid_magic_returns_error() {
    let mut buf = BytesMut::new();
    buf.put_u8(0xDE); // bad magic
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(Opcode::Connect as u8);
    buf.put_u8(0);
    buf.put_u32(4); // remaining_length = 4 (request_id)
    buf.put_u32(0); // request_id

    let result = Frame::decode(&mut buf);
    assert!(matches!(result, Err(StorageError::InvalidFrame { .. })));
}

#[test]
fn unknown_opcode_returns_error() {
    let mut buf = BytesMut::new();
    buf.put_u8(MAGIC);
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(0xFE); // invalid opcode
    buf.put_u8(0);
    buf.put_u32(0); // remaining_length = 0

    let result = Frame::decode(&mut buf);
    assert!(matches!(
        result,
        Err(StorageError::UnknownOpcode { opcode: 0xFE, .. })
    ));
}

#[test]
fn multiple_frames_in_buffer() {
    let f1 = sample_append_frame();
    let f2 = Frame::new(
        VariableHeader::QueryOffset {
            request_id: 99,
            stream_id: StreamId(200),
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
fn heartbeat_frame_with_payload() {
    let frame = Frame::new(
        VariableHeader::Heartbeat { request_id: 7 },
        Some(Bytes::from_static(b"metrics-data")),
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::Heartbeat);
    assert_eq!(decoded.request_id(), 7);
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"metrics-data")));
}

#[test]
fn connect_ack_minimal() {
    let frame = Frame::new(VariableHeader::ConnectAck { request_id: 1 }, None);

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    // 8 (fixed) + 4 (request_id) = 12 bytes total
    assert_eq!(buf.len(), 12);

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
    // 8 (fixed) + 4 (stream_id) + 4 (extent_id) + 4 (epoch) + 8 (offset) = 28 bytes
    assert_eq!(buf.len(), 28);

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
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.offset(), Offset(42));
    assert_eq!(decoded.stream_id(), StreamId(1));
    assert_eq!(decoded.epoch(), Epoch(3));
    assert_eq!(decoded.extent_id(), ExtentId(2));
}

#[test]
fn read_with_count() {
    let frame = Frame::new(
        VariableHeader::Read {
            request_id: 5,
            stream_id: StreamId(10),
            extent_id: ExtentId(2),
            offset: Offset(50),
            count: 20,
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.count(), 20);
    assert_eq!(decoded.offset(), Offset(50));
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
    // 8 (fixed) + 4 + 4 + 4 = 20
    assert_eq!(buf.len(), 20);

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
    // 8 (fixed) + 4 + 4 + 8 + 4 + 2 + 14 = 44
    assert_eq!(buf.len(), 44);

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
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"stream sealed")));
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
    // 8 (fixed) + 4 + 4 + 4 + 4 + 8 = 32
    assert_eq!(buf.len(), 32);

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
    let frame = Frame::new(
        VariableHeader::SealExtentNodeResp {
            request_id: 5,
            stream_id: StreamId(20),
            epoch: Epoch(4),
            extent_id: ExtentId(8),
            start_offset: 100,
            end_offset: 500,
        },
        Some(Bytes::from_static(b"extra-data")),
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    // 8 (fixed) + 4 + 4 + 4 + 4 + 8 + 8 = 40 (vh) + 4 + 10 = 54
    assert_eq!(buf.len(), 54);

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
            ..
        } => {
            assert_eq!(*start_offset, 100);
            assert_eq!(*end_offset, 500);
        }
        _ => panic!("expected SealExtentNodeResp"),
    }
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"extra-data")));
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
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"node error")));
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
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"extent sealed")));
}

#[test]
fn read_resp_with_count() {
    let frame = Frame::new(
        VariableHeader::ReadResp {
            request_id: 3,
            stream_id: StreamId(1),
            offset: Offset(0),
            count: 5,
        },
        Some(Bytes::from_static(b"messages")),
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.count(), 5);
    assert_eq!(decoded.payload, Some(Bytes::from_static(b"messages")));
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
            policy: ExtentPolicy {
                cache: 4,
                min_capacity: 8_388_608,
                max_capacity: 268_435_456,
                scale_factor: 8,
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
fn update_extent_flushed_round_trip() {
    let frame = Frame::new(
        VariableHeader::UpdateExtentFlushed {
            stream_id: StreamId(91),
            epoch: Epoch(5),
            extent_id: ExtentId(17),
            start_offset: Offset(1_234),
            end_offset: Offset(9_999),
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::UpdateExtent);
    assert_eq!(decoded.flags(), 0x02); // FLAG_EXTENT_FLUSHED
    match &decoded.variable_header {
        VariableHeader::UpdateExtentFlushed {
            stream_id,
            epoch,
            extent_id,
            start_offset,
            end_offset,
        } => {
            assert_eq!(*stream_id, StreamId(91));
            assert_eq!(*epoch, Epoch(5));
            assert_eq!(*extent_id, ExtentId(17));
            assert_eq!(*start_offset, Offset(1_234));
            assert_eq!(*end_offset, Offset(9_999));
        }
        _ => panic!("expected UpdateExtentFlushed"),
    }
    assert!(decoded.payload.is_none());
    assert!(buf.is_empty());
}

#[test]
fn register_extent_round_trip() {
    let payload = crate::payload::build_register_extent_payload(&["127.0.0.1:9802"]);
    let payload_len = payload.len();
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
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 8 * 1024 * 1024,
                    max_capacity: 256 * 1024 * 1024,
                    scale_factor: 2,
                },
            },
        },
        Some(payload),
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    // 8 (fixed) + 38 (variable header incl. start_offset) + 4 (payload len) + payload
    assert_eq!(buf.len(), 8 + 38 + 4 + payload_len);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::RegisterExtent);
    match &decoded.variable_header {
        VariableHeader::RegisterExtent {
            request_id,
            extent_id,
            role,
            start_offset,
            config,
        } => {
            assert_eq!(*request_id, 9);
            assert_eq!(*extent_id, ExtentId(7));
            assert_eq!(*role, 0);
            assert_eq!(*start_offset, Offset(1_000));
            assert_eq!(config.stream_id, StreamId(42));
            assert_eq!(config.replication_factor, 2);
            assert_eq!(config.epoch, Epoch(3));
        }
        _ => panic!("expected RegisterExtent"),
    }
    assert!(buf.is_empty());
}

#[test]
fn decode_rejects_oversized_remaining_length_without_allocating() {
    use bytes::BufMut;
    use common::errors::StorageError;
    use common::types::{MAGIC, PROTOCOL_VERSION};

    let mut buf = BytesMut::new();
    buf.put_u8(MAGIC);
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(Opcode::Append as u8);
    buf.put_u8(0);
    // Declare remaining_length > MAX_FRAME_BODY_LEN.
    buf.put_u32((crate::frame::MAX_FRAME_BODY_LEN as u32) + 1);

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn decode_rejects_truncated_body_without_panicking() {
    use bytes::BufMut;
    use common::errors::StorageError;
    use common::types::{MAGIC, PROTOCOL_VERSION};

    let mut buf = BytesMut::new();
    buf.put_u8(MAGIC);
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(Opcode::Append as u8);
    buf.put_u8(0);
    // Append requires at least 12 bytes of variable header + 4 bytes payload len,
    // provide only 4 bytes.
    buf.put_u32(4);
    buf.put_u32(123);

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn decode_rejects_invalid_response_and_error_flag_combo() {
    use bytes::BufMut;
    use common::errors::StorageError;
    use common::types::{FLAG_RESPONSE, FLAG_RESPONSE_ERROR, MAGIC, PROTOCOL_VERSION};

    let mut buf = BytesMut::new();
    buf.put_u8(MAGIC);
    buf.put_u8(PROTOCOL_VERSION);
    buf.put_u8(Opcode::Heartbeat as u8);
    buf.put_u8(FLAG_RESPONSE | FLAG_RESPONSE_ERROR);
    buf.put_u32(4);
    buf.put_u32(7);

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn heartbeat_ack_uses_response_flag_and_no_payload() {
    use common::types::FLAG_RESPONSE;

    let frame = Frame::new(VariableHeader::HeartbeatAck { request_id: 55 }, None);
    assert_eq!(frame.flags(), FLAG_RESPONSE);

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    // 8-byte fixed header + 4-byte request_id only (no payload length prefix).
    assert_eq!(buf.len(), 12);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.flags(), FLAG_RESPONSE);
    assert!(matches!(
        decoded.variable_header,
        VariableHeader::HeartbeatAck { request_id: 55 }
    ));
    assert!(decoded.payload.is_none());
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
fn try_encode_rejects_u16_overflow_stream_name() {
    use common::errors::StorageError;

    let huge_name = Bytes::from(vec![b'a'; (u16::MAX as usize) + 1]);
    let frame = Frame::new(
        VariableHeader::CreateStream {
            request_id: 1,
            stream_name: huge_name,
            replication_factor: 1,
            storage_class: StorageClass::S3,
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
    let key = Bytes::from_static(b"prod/data/91/1234_9999.dat");
    let frame = Frame::new(
        VariableHeader::UpdateExtentFlushed {
            stream_id: StreamId(91),
            epoch: Epoch(5),
            extent_id: ExtentId(17),
            start_offset: Offset(1_234),
            end_offset: Offset(9_999),
        },
        Some(key.clone()),
    );
    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.payload, Some(key));
}

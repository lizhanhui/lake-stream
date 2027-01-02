use bytes::{BufMut, Bytes, BytesMut};
use common::errors::StorageError;
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, FLAG_RESPONSE, FLAG_SEAL_COMMIT, FLAG_SYSTEM_TICK,
    METADATA_LENGTH_FIELD_LEN, Offset, Opcode, PROTOCOL_VERSION, StorageClass, StreamConfig,
    StreamId, TimestampType,
};

use super::super::{Frame, VariableHeader};
use super::assert_length_field_framing;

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
        },
        None,
    );

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.opcode(), Opcode::CreateStream);
    assert_eq!(decoded.request_id(), 5);
    assert_eq!(decoded.stream_id(), StreamId(42));
    assert!(matches!(
        decoded.variable_header,
        VariableHeader::CreateStreamResp {
            request_id: 5,
            stream_id: StreamId(42),
        }
    ));
    assert!(decoded.payload.is_none());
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
            journal_enabled: true,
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
            journal_enabled,
        } => {
            assert_eq!(*request_id, 7);
            assert_eq!(*incarnation_id, 0xDEAD_BEEF_CAFE_0001);
            assert!(*journal_enabled);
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
fn update_extent_immutable_ack_error_and_forward_flushed_round_trip() {
    let sealed = Frame::new(
        VariableHeader::UpdateExtentImmutable {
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
        VariableHeader::UpdateExtentImmutable {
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
        other => panic!("expected UpdateExtentImmutable, got {other:?}"),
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
        &crate::fb::lake_stream::rpc::HeartbeatAckArgs {
            request_id: 7,
            arena_hints: None,
        },
    );
    let meta = crate::fb::lake_stream::rpc::FrameMetadata::create(
        &mut fbb,
        &crate::fb::lake_stream::rpc::FrameMetadataArgs {
            version: PROTOCOL_VERSION,
            flags: FLAG_RESPONSE | FLAG_RESPONSE_ERROR,
            message_type: crate::fb::lake_stream::rpc::Message::HeartbeatAck,
            message: Some(hb.as_union_value()),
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

    let err = Frame::decode(&mut buf).unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
}

#[test]
fn heartbeat_ack_uses_response_flag_and_no_payload() {
    let hints = vec![
        common::types::ArenaHint {
            addr: "10.0.0.1:9800".into(),
            multiplier: 4,
        },
        common::types::ArenaHint {
            addr: "10.0.0.2:9800".into(),
            multiplier: 2,
        },
    ];
    let frame = Frame::new(
        VariableHeader::HeartbeatAck {
            request_id: 55,
            arena_hints: hints.clone(),
        },
        None,
    );
    assert_eq!(frame.flags(), FLAG_RESPONSE);

    let mut buf = BytesMut::new();
    frame.encode(&mut buf);
    assert_length_field_framing(&buf, &[]);

    let decoded = Frame::decode(&mut buf).unwrap().unwrap();
    assert_eq!(decoded.flags(), FLAG_RESPONSE);
    assert_eq!(
        decoded.variable_header,
        VariableHeader::HeartbeatAck {
            request_id: 55,
            arena_hints: hints,
        }
    );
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

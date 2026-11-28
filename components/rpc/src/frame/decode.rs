use bytes::{Buf, Bytes, BytesMut};
use common::errors::{InternalSnafu, InvalidFrameSnafu, StorageError, UnknownOpcodeSnafu};
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, FLAG_DESCRIBE_STREAM_BY_NAME, FLAG_EXTENT_FLUSHED,
    FLAG_EXTENT_PROGRESS, FLAG_EXTENT_SEALED, FLAG_FORWARD_APPEND, FLAG_FORWARD_CHECKSUM,
    FLAG_FORWARD_FLUSHED, FLAG_FORWARD_INIT_EXTENT, FLAG_RESPONSE, FLAG_RESPONSE_ERROR,
    FLAG_SEAL_COMMIT, FLAG_SEAL_COMMIT_RESP, HEADER_LEN, MAGIC, Offset, Opcode, PROTOCOL_VERSION,
    StorageClass, StreamConfig, StreamId,
};

use super::{FixedHeader, Frame, MAX_FRAME_BODY_LEN, VariableHeader};

#[inline]
fn take_u8(body: &mut BytesMut, ctx: &'static str) -> Result<u8, StorageError> {
    if body.remaining() < 1 {
        return Err(InvalidFrameSnafu {
            message: format!("truncated frame while reading {ctx}"),
        }
        .build());
    }
    Ok(body.get_u8())
}

#[inline]
fn take_u16(body: &mut BytesMut, ctx: &'static str) -> Result<u16, StorageError> {
    if body.remaining() < 2 {
        return Err(InvalidFrameSnafu {
            message: format!("truncated frame while reading {ctx}"),
        }
        .build());
    }
    Ok(body.get_u16())
}

#[inline]
fn take_u32(body: &mut BytesMut, ctx: &'static str) -> Result<u32, StorageError> {
    if body.remaining() < 4 {
        return Err(InvalidFrameSnafu {
            message: format!("truncated frame while reading {ctx}"),
        }
        .build());
    }
    Ok(body.get_u32())
}

#[inline]
fn take_u64(body: &mut BytesMut, ctx: &'static str) -> Result<u64, StorageError> {
    if body.remaining() < 8 {
        return Err(InvalidFrameSnafu {
            message: format!("truncated frame while reading {ctx}"),
        }
        .build());
    }
    Ok(body.get_u64())
}

#[inline]
fn take_bytes(body: &mut BytesMut, len: usize, ctx: &'static str) -> Result<Bytes, StorageError> {
    if body.remaining() < len {
        return Err(InvalidFrameSnafu {
            message: format!(
                "truncated frame while reading {ctx}: need {len} bytes, have {}",
                body.remaining()
            ),
        }
        .build());
    }
    Ok(body.split_to(len).freeze())
}

impl Frame {
    /// Try to decode a frame from the source buffer.
    ///
    /// Returns `Ok(None)` if there is not enough data yet.
    /// Rejects frames whose `remaining_length` exceeds [`MAX_FRAME_BODY_LEN`]
    /// before allocating/reserving buffer space (Finding 19).
    pub fn decode(src: &mut BytesMut) -> Result<Option<Frame>, StorageError> {
        if src.len() < HEADER_LEN {
            return Ok(None);
        }

        // Validate fixed header fields before reserving or buffering the body.
        let magic = src[0];
        if magic != MAGIC {
            return Err(InvalidFrameSnafu {
                message: format!("bad magic: expected 0x{MAGIC:02X}, got 0x{magic:02X}"),
            }
            .build());
        }

        let version = src[1];
        if version != PROTOCOL_VERSION {
            return Err(InvalidFrameSnafu {
                message: format!("unsupported version: {version}"),
            }
            .build());
        }

        let opcode_byte = src[2];
        let opcode = Opcode::from_u8(opcode_byte).ok_or_else(|| {
            UnknownOpcodeSnafu {
                opcode: opcode_byte,
            }
            .build()
        })?;

        let flags = src[3];
        if flags & FLAG_RESPONSE_ERROR != 0 && flags & FLAG_RESPONSE != 0 {
            return Err(InvalidFrameSnafu {
                message: format!("invalid flag combination: {flags:#04x}"),
            }
            .build());
        }

        // Peek at remaining_length and enforce maximum BEFORE reserving memory.
        let remaining_len = u32::from_be_bytes([src[4], src[5], src[6], src[7]]) as usize;
        if remaining_len > MAX_FRAME_BODY_LEN {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "frame remaining_length {remaining_len} exceeds maximum {MAX_FRAME_BODY_LEN}"
                ),
            }
            .build());
        }

        let total_len = HEADER_LEN + remaining_len;
        if src.len() < total_len {
            src.reserve(total_len - src.len());
            return Ok(None);
        }

        // Consume the 8-byte fixed header and split out the exact body slice.
        src.advance(HEADER_LEN);
        let mut body_buf = src.split_to(remaining_len);

        let (variable_header, payload) =
            Self::decode_variable_header(opcode, flags, &mut body_buf)?;

        if body_buf.has_remaining() {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "unexpected {} trailing byte(s) in {:?} frame",
                    body_buf.remaining(),
                    opcode
                ),
            }
            .build());
        }

        Ok(Some(Frame {
            header: FixedHeader {
                opcode,
                version,
                flags,
            },
            variable_header,
            payload,
        }))
    }

    fn decode_variable_header(
        opcode: Opcode,
        flags: u8,
        body: &mut BytesMut,
    ) -> Result<(VariableHeader, Option<Bytes>), StorageError> {
        match opcode {
            // ── Append: request (0x00 / 0x02), ack (0x01), error (0x80) ──
            Opcode::Append => {
                let request_id = take_u32(body, "Append.request_id")?;
                let stream_id = StreamId(take_u32(body, "Append.stream_id")?);
                let epoch = Epoch(take_u32(body, "Append.epoch")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let extent_id = ExtentId(take_u32(body, "AppendAckError.extent_id")?);
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "AppendAckError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown Append error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::AppendAckError {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let extent_id = ExtentId(take_u32(body, "AppendAck.extent_id")?);
                    let offset = Offset(take_u64(body, "AppendAck.offset")?);
                    Ok((
                        VariableHeader::AppendAck {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id,
                            offset,
                        },
                        None,
                    ))
                } else {
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::Append {
                            request_id,
                            stream_id,
                            epoch,
                        },
                        payload,
                    ))
                }
            }
            // ── Read: request (0x00), response (0x01), error (0x80) ──
            Opcode::Read => {
                let request_id = take_u32(body, "Read.request_id")?;
                let stream_id = StreamId(take_u32(body, "Read.stream_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let extent_id = ExtentId(take_u32(body, "ReadRespError.extent_id")?);
                    let offset = Offset(take_u64(body, "ReadRespError.offset")?);
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "ReadRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown Read error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::ReadRespError {
                            request_id,
                            stream_id,
                            extent_id,
                            offset,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let offset = Offset(take_u64(body, "ReadResp.offset")?);
                    let count = take_u32(body, "ReadResp.count")?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::ReadResp {
                            request_id,
                            stream_id,
                            offset,
                            count,
                        },
                        payload,
                    ))
                } else {
                    let extent_id = ExtentId(take_u32(body, "Read.extent_id")?);
                    let offset = Offset(take_u64(body, "Read.offset")?);
                    let count = take_u32(body, "Read.count")?;
                    Ok((
                        VariableHeader::Read {
                            request_id,
                            stream_id,
                            extent_id,
                            offset,
                            count,
                        },
                        None,
                    ))
                }
            }
            // ── SealStreamManager: request (0x00), response (0x01), error (0x80) ──
            Opcode::SealStreamManager => {
                let request_id = take_u32(body, "SealStreamManager.request_id")?;
                let stream_id = StreamId(take_u32(body, "SealStreamManager.stream_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code = ErrorCode::from_u16(take_u16(
                        body,
                        "SealStreamManagerRespError.error_code",
                    )?)
                    .ok_or_else(|| {
                        InvalidFrameSnafu {
                            message: "unknown SealStreamManager error code",
                        }
                        .build()
                    })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::SealStreamManagerRespError {
                            request_id,
                            stream_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let offset = Offset(take_u64(body, "SealStreamManagerResp.offset")?);
                    let new_epoch = Epoch(take_u32(body, "SealStreamManagerResp.new_epoch")?);
                    let addr_len = take_u16(body, "SealStreamManagerResp.addr_len")? as usize;
                    let primary_addr =
                        take_bytes(body, addr_len, "SealStreamManagerResp.primary_addr")?;
                    Ok((
                        VariableHeader::SealStreamManagerResp {
                            request_id,
                            stream_id,
                            offset,
                            new_epoch,
                            primary_addr,
                        },
                        None,
                    ))
                } else {
                    let epoch = Epoch(take_u32(body, "SealStreamManagerRequest.epoch")?);
                    Ok((
                        VariableHeader::SealStreamManagerRequest {
                            request_id,
                            stream_id,
                            epoch,
                        },
                        None,
                    ))
                }
            }
            // ── SealExtentNode: prepare (0x00), response (0x01), error (0x80), commit (0x02), commit_resp (0x03) ──
            Opcode::SealExtentNode => {
                if flags == FLAG_SEAL_COMMIT_RESP {
                    let request_id = take_u32(body, "SealExtentNodeCommitResp.request_id")?;
                    let stream_id = StreamId(take_u32(body, "SealExtentNodeCommitResp.stream_id")?);
                    let extent_id = ExtentId(take_u32(body, "SealExtentNodeCommitResp.extent_id")?);
                    return Ok((
                        VariableHeader::SealExtentNodeCommitResp {
                            request_id,
                            stream_id,
                            extent_id,
                        },
                        None,
                    ));
                }
                if flags & FLAG_SEAL_COMMIT != 0 {
                    let request_id = take_u32(body, "SealExtentNodeCommit.request_id")?;
                    let stream_id = StreamId(take_u32(body, "SealExtentNodeCommit.stream_id")?);
                    let extent_id = ExtentId(take_u32(body, "SealExtentNodeCommit.extent_id")?);
                    let epoch = Epoch(take_u32(body, "SealExtentNodeCommit.epoch")?);
                    let start_offset = take_u64(body, "SealExtentNodeCommit.start_offset")?;
                    let end_offset = take_u64(body, "SealExtentNodeCommit.end_offset")?;
                    return Ok((
                        VariableHeader::SealExtentNodeCommit {
                            request_id,
                            stream_id,
                            extent_id,
                            epoch,
                            start_offset,
                            end_offset,
                        },
                        None,
                    ));
                }
                let request_id = take_u32(body, "SealExtentNode.request_id")?;
                let stream_id = StreamId(take_u32(body, "SealExtentNode.stream_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "SealExtentNodeRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown SealExtentNode error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::SealExtentNodeRespError {
                            request_id,
                            stream_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let epoch = Epoch(take_u32(body, "SealExtentNodeResp.epoch")?);
                    let extent_id = ExtentId(take_u32(body, "SealExtentNodeResp.extent_id")?);
                    let start_offset = take_u64(body, "SealExtentNodeResp.start_offset")?;
                    let end_offset = take_u64(body, "SealExtentNodeResp.end_offset")?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::SealExtentNodeResp {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id,
                            start_offset,
                            end_offset,
                        },
                        payload,
                    ))
                } else {
                    let epoch = Epoch(take_u32(body, "SealExtentNodePrepare.epoch")?);
                    let extent_id_from =
                        ExtentId(take_u32(body, "SealExtentNodePrepare.extent_id_from")?);
                    let start_offset = take_u64(body, "SealExtentNodePrepare.start_offset")?;
                    Ok((
                        VariableHeader::SealExtentNodePrepare {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id_from,
                            start_offset,
                        },
                        None,
                    ))
                }
            }
            // ── CreateStream: request (0x00), response (0x01), error (0x80) ──
            Opcode::CreateStream => {
                let request_id = take_u32(body, "CreateStream.request_id")?;
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "CreateStreamRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown CreateStream error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::CreateStreamRespError {
                            request_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let stream_id = StreamId(take_u32(body, "CreateStreamResp.stream_id")?);
                    let extent_id = ExtentId(take_u32(body, "CreateStreamResp.extent_id")?);
                    let epoch = Epoch(take_u32(body, "CreateStreamResp.epoch")?);
                    let addr_len = take_u16(body, "CreateStreamResp.addr_len")? as usize;
                    let primary_addr = take_bytes(body, addr_len, "CreateStreamResp.primary_addr")?;
                    Ok((
                        VariableHeader::CreateStreamResp {
                            request_id,
                            stream_id,
                            extent_id,
                            epoch,
                            primary_addr,
                        },
                        None,
                    ))
                } else {
                    let name_len = take_u16(body, "CreateStream.name_len")? as usize;
                    let stream_name = take_bytes(body, name_len, "CreateStream.stream_name")?;
                    let replication_factor = take_u8(body, "CreateStream.replication_factor")?;
                    let min_capacity = take_u32(body, "CreateStream.min_capacity")?;
                    let max_capacity = take_u32(body, "CreateStream.max_capacity")?;
                    let cache = take_u16(body, "CreateStream.cache")?;
                    let scale_factor = take_u8(body, "CreateStream.scale_factor")?;
                    let storage_class =
                        StorageClass::from_u8(take_u8(body, "CreateStream.storage_class")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown storage class",
                                }
                                .build()
                            })?;
                    Ok((
                        VariableHeader::CreateStream {
                            request_id,
                            stream_name,
                            replication_factor,
                            storage_class,
                            policy: ExtentPolicy {
                                cache,
                                min_capacity,
                                max_capacity,
                                scale_factor,
                            },
                        },
                        None,
                    ))
                }
            }
            // ── QueryOffset: request (0x00), response (0x01), error (0x80) ──
            Opcode::QueryOffset => {
                let request_id = take_u32(body, "QueryOffset.request_id")?;
                let stream_id = StreamId(take_u32(body, "QueryOffset.stream_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "QueryOffsetRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown QueryOffset error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::QueryOffsetRespError {
                            request_id,
                            stream_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let offset = Offset(take_u64(body, "QueryOffsetResp.offset")?);
                    Ok((
                        VariableHeader::QueryOffsetResp {
                            request_id,
                            stream_id,
                            offset,
                        },
                        None,
                    ))
                } else {
                    Ok((
                        VariableHeader::QueryOffset {
                            request_id,
                            stream_id,
                        },
                        None,
                    ))
                }
            }
            // ── Connect: request (0x00), ack (0x01), error (0x80) ──
            Opcode::Connect => {
                let request_id = take_u32(body, "Connect.request_id")?;
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "ConnectAckError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown Connect error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::ConnectAckError {
                            request_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    Ok((VariableHeader::ConnectAck { request_id }, None))
                } else {
                    let payload = Self::read_payload(body)?;
                    Ok((VariableHeader::Connect { request_id }, payload))
                }
            }
            // ── Disconnect: request (0x00), ack (0x01), error (0x80) ──
            Opcode::Disconnect => {
                let request_id = take_u32(body, "Disconnect.request_id")?;
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "DisconnectAckError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown Disconnect error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::DisconnectAckError {
                            request_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    Ok((VariableHeader::DisconnectAck { request_id }, None))
                } else {
                    let payload = Self::read_payload(body)?;
                    Ok((VariableHeader::Disconnect { request_id }, payload))
                }
            }
            // ── Heartbeat: request (0x00), ack (0x01), error (0x80) ──
            Opcode::Heartbeat => {
                let request_id = take_u32(body, "Heartbeat.request_id")?;
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "HeartbeatError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown Heartbeat error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::HeartbeatError {
                            request_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    Ok((VariableHeader::HeartbeatAck { request_id }, None))
                } else {
                    let payload = Self::read_payload(body)?;
                    Ok((VariableHeader::Heartbeat { request_id }, payload))
                }
            }
            // ── RegisterExtent: request (0x00), ack (0x01), error (0x80) ──
            Opcode::RegisterExtent => {
                let request_id = take_u32(body, "RegisterExtent.request_id")?;
                let stream_id = StreamId(take_u32(body, "RegisterExtent.stream_id")?);
                let extent_id = ExtentId(take_u32(body, "RegisterExtent.extent_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "RegisterExtentAckError.error_code")?)
                            .ok_or_else(|| {
                            InvalidFrameSnafu {
                                message: "unknown RegisterExtent error code",
                            }
                            .build()
                        })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::RegisterExtentAckError {
                            request_id,
                            stream_id,
                            extent_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    Ok((
                        VariableHeader::RegisterExtentAck {
                            request_id,
                            stream_id,
                            extent_id,
                        },
                        None,
                    ))
                } else {
                    let role = take_u8(body, "RegisterExtent.role")?;
                    let replication_factor = take_u8(body, "RegisterExtent.replication_factor")?;
                    let epoch = Epoch(take_u32(body, "RegisterExtent.epoch")?);
                    let start_offset = Offset(take_u64(body, "RegisterExtent.start_offset")?);
                    let cache = take_u16(body, "RegisterExtent.cache")?;
                    let min_capacity = take_u32(body, "RegisterExtent.min_capacity")?;
                    let max_capacity = take_u32(body, "RegisterExtent.max_capacity")?;
                    let scale_factor = take_u8(body, "RegisterExtent.scale_factor")?;
                    let storage_class =
                        StorageClass::from_u8(take_u8(body, "RegisterExtent.storage_class")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown storage class",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::RegisterExtent {
                            request_id,
                            extent_id,
                            role,
                            start_offset,
                            config: StreamConfig {
                                stream_id,
                                replication_factor,
                                epoch,
                                storage_class,
                                policy: ExtentPolicy {
                                    cache,
                                    min_capacity,
                                    max_capacity,
                                    scale_factor,
                                },
                            },
                        },
                        payload,
                    ))
                }
            }
            // ── Watermark: fire-and-forget ──
            Opcode::Watermark => {
                let stream_id = StreamId(take_u32(body, "Watermark.stream_id")?);
                let extent_id = ExtentId(take_u32(body, "Watermark.extent_id")?);
                let epoch = Epoch(take_u32(body, "Watermark.epoch")?);
                let offset = Offset(take_u64(body, "Watermark.offset")?);
                Ok((
                    VariableHeader::Watermark {
                        stream_id,
                        extent_id,
                        epoch,
                        offset,
                    },
                    None,
                ))
            }
            // ── Forward: flag-based variants (append/init/checksum/flushed) ──
            Opcode::Forward => {
                let stream_id = StreamId(take_u32(body, "Forward.stream_id")?);
                let extent_id = ExtentId(take_u32(body, "Forward.extent_id")?);
                let epoch = Epoch(take_u32(body, "Forward.epoch")?);
                match flags {
                    FLAG_FORWARD_CHECKSUM => {
                        let checksum = take_u32(body, "ForwardChecksum.checksum")?;
                        let committed_bytes = take_u64(body, "ForwardChecksum.committed_bytes")?;
                        Ok((
                            VariableHeader::ForwardChecksum {
                                stream_id,
                                extent_id,
                                epoch,
                                checksum,
                                committed_bytes,
                            },
                            None,
                        ))
                    }
                    FLAG_FORWARD_FLUSHED => Ok((
                        VariableHeader::ForwardFlushed {
                            stream_id,
                            extent_id,
                            epoch,
                        },
                        None,
                    )),
                    FLAG_FORWARD_APPEND => {
                        let offset = Offset(take_u64(body, "Forward.offset")?);
                        let byte_pos = take_u64(body, "Forward.byte_pos")?;
                        let payload = Self::read_payload(body)?;
                        Ok((
                            VariableHeader::Forward {
                                stream_id,
                                extent_id,
                                epoch,
                                offset,
                                byte_pos,
                            },
                            payload,
                        ))
                    }
                    FLAG_FORWARD_INIT_EXTENT => {
                        let start_offset =
                            Offset(take_u64(body, "ForwardInitExtent.start_offset")?);
                        let extent_capacity = take_u32(body, "ForwardInitExtent.extent_capacity")?;
                        let cache_extents = take_u16(body, "ForwardInitExtent.cache_extents")?;
                        let min_extent_capacity =
                            take_u32(body, "ForwardInitExtent.min_extent_capacity")?;
                        let max_extent_capacity =
                            take_u32(body, "ForwardInitExtent.max_extent_capacity")?;
                        let extent_growth_factor =
                            take_u8(body, "ForwardInitExtent.extent_growth_factor")?;
                        let storage_class = StorageClass::from_u8(take_u8(
                            body,
                            "ForwardInitExtent.storage_class",
                        )?)
                        .ok_or_else(|| {
                            InvalidFrameSnafu {
                                message: "unknown storage class",
                            }
                            .build()
                        })?;
                        Ok((
                            VariableHeader::ForwardInitExtent {
                                stream_id,
                                extent_id,
                                epoch,
                                start_offset,
                                extent_capacity,
                                cache_extents,
                                min_extent_capacity,
                                max_extent_capacity,
                                extent_growth_factor,
                                storage_class,
                            },
                            None,
                        ))
                    }
                    _ => Err(InvalidFrameSnafu {
                        message: format!("unknown Forward flag: {flags:#x}"),
                    }
                    .build()),
                }
            }
            // ── StreamManagerMembershipChange: fire-and-forget ──
            Opcode::StreamManagerMembershipChange => {
                let payload = Self::read_payload(body)?;
                Ok((VariableHeader::StreamManagerMembershipChange, payload))
            }
            // ── DescribeStream: request (0x00 or 0x02 for by-name), response (0x01), error (0x80) ──
            Opcode::DescribeStream => {
                let request_id = take_u32(body, "DescribeStream.request_id")?;
                let stream_id = StreamId(take_u32(body, "DescribeStream.stream_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "DescribeStreamRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown DescribeStream error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::DescribeStreamRespError {
                            request_id,
                            stream_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::DescribeStreamResp {
                            request_id,
                            stream_id,
                        },
                        payload,
                    ))
                } else {
                    let count = take_u32(body, "DescribeStream.count")?;
                    let stream_name = if flags & FLAG_DESCRIBE_STREAM_BY_NAME != 0 {
                        let name_len = take_u16(body, "DescribeStream.name_len")? as usize;
                        Some(take_bytes(body, name_len, "DescribeStream.stream_name")?)
                    } else {
                        None
                    };
                    Ok((
                        VariableHeader::DescribeStream {
                            request_id,
                            stream_id,
                            count,
                            stream_name,
                        },
                        None,
                    ))
                }
            }
            // ── DescribeExtent: request (0x00), response (0x01), error (0x80) ──
            Opcode::DescribeExtent => {
                let request_id = take_u32(body, "DescribeExtent.request_id")?;
                let stream_id = StreamId(take_u32(body, "DescribeExtent.stream_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let extent_id = ExtentId(take_u32(body, "DescribeExtentRespError.extent_id")?);
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "DescribeExtentRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown DescribeExtent error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::DescribeExtentRespError {
                            request_id,
                            stream_id,
                            extent_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::DescribeExtentResp {
                            request_id,
                            stream_id,
                        },
                        payload,
                    ))
                } else {
                    let extent_id = ExtentId(take_u32(body, "DescribeExtent.extent_id")?);
                    Ok((
                        VariableHeader::DescribeExtent {
                            request_id,
                            stream_id,
                            extent_id,
                        },
                        None,
                    ))
                }
            }
            // ── Seek: request (0x00), response (0x01), error (0x80) ──
            Opcode::Seek => {
                let request_id = take_u32(body, "Seek.request_id")?;
                let stream_id = StreamId(take_u32(body, "Seek.stream_id")?);
                let offset = Offset(take_u64(body, "Seek.offset")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "SeekRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown Seek error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::SeekRespError {
                            request_id,
                            stream_id,
                            offset,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::SeekResp {
                            request_id,
                            stream_id,
                            offset,
                        },
                        payload,
                    ))
                } else {
                    Ok((
                        VariableHeader::Seek {
                            request_id,
                            stream_id,
                            offset,
                        },
                        None,
                    ))
                }
            }
            // ── UpdateExtent: fire-and-forget, flag-based variants ──
            Opcode::UpdateExtent => {
                let stream_id = StreamId(take_u32(body, "UpdateExtent.stream_id")?);
                let epoch = Epoch(take_u32(body, "UpdateExtent.epoch")?);
                match flags {
                    FLAG_EXTENT_SEALED => {
                        let sealed_extent_id =
                            ExtentId(take_u32(body, "UpdateExtentSealed.sealed_extent_id")?);
                        let end_offset = Offset(take_u64(body, "UpdateExtentSealed.end_offset")?);
                        let new_extent_id =
                            ExtentId(take_u32(body, "UpdateExtentSealed.new_extent_id")?);
                        let new_extent_capacity =
                            take_u32(body, "UpdateExtentSealed.new_extent_capacity")?;
                        Ok((
                            VariableHeader::UpdateExtentSealed {
                                stream_id,
                                epoch,
                                sealed_extent_id,
                                end_offset,
                                new_extent_id,
                                new_extent_capacity,
                            },
                            None,
                        ))
                    }
                    FLAG_EXTENT_PROGRESS => {
                        let extent_id = ExtentId(take_u32(body, "UpdateExtentProgress.extent_id")?);
                        let current_offset =
                            Offset(take_u64(body, "UpdateExtentProgress.current_offset")?);
                        Ok((
                            VariableHeader::UpdateExtentProgress {
                                stream_id,
                                epoch,
                                extent_id,
                                current_offset,
                            },
                            None,
                        ))
                    }
                    FLAG_EXTENT_FLUSHED => {
                        let extent_id = ExtentId(take_u32(body, "UpdateExtentFlushed.extent_id")?);
                        let start_offset =
                            Offset(take_u64(body, "UpdateExtentFlushed.start_offset")?);
                        let end_offset = Offset(take_u64(body, "UpdateExtentFlushed.end_offset")?);
                        let payload = if body.has_remaining() {
                            Self::read_payload(body)?
                        } else {
                            None
                        };
                        Ok((
                            VariableHeader::UpdateExtentFlushed {
                                stream_id,
                                epoch,
                                extent_id,
                                start_offset,
                                end_offset,
                            },
                            payload,
                        ))
                    }
                    _ => Err(InternalSnafu {
                        message: format!("unknown UpdateExtent flag: {flags:#x}"),
                    }
                    .build()),
                }
            }
            // ── ReportExtents: request (0x00), response (0x01), error (0x80) ──
            Opcode::ReportExtents => {
                let request_id = take_u32(body, "ReportExtents.request_id")?;
                let stream_id = StreamId(take_u32(body, "ReportExtents.stream_id")?);
                let epoch = Epoch(take_u32(body, "ReportExtents.epoch")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "ReportExtentsRespError.error_code")?)
                            .ok_or_else(|| {
                            InvalidFrameSnafu {
                                message: "unknown ReportExtents error code",
                            }
                            .build()
                        })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::ReportExtentsRespError {
                            request_id,
                            stream_id,
                            epoch,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::ReportExtentsResp {
                            request_id,
                            stream_id,
                            epoch,
                        },
                        payload,
                    ))
                } else {
                    Ok((
                        VariableHeader::ReportExtents {
                            request_id,
                            stream_id,
                            epoch,
                        },
                        None,
                    ))
                }
            }
            // ── FlushExtent: request (0x00), response (0x01), error (0x80) ──
            Opcode::FlushExtent => {
                let request_id = take_u32(body, "FlushExtent.request_id")?;
                let stream_id = StreamId(take_u32(body, "FlushExtent.stream_id")?);
                let extent_id = ExtentId(take_u32(body, "FlushExtent.extent_id")?);
                if flags & FLAG_RESPONSE_ERROR != 0 {
                    let error_code =
                        ErrorCode::from_u16(take_u16(body, "FlushExtentRespError.error_code")?)
                            .ok_or_else(|| {
                                InvalidFrameSnafu {
                                    message: "unknown FlushExtent error code",
                                }
                                .build()
                            })?;
                    let payload = Self::read_payload(body)?;
                    Ok((
                        VariableHeader::FlushExtentRespError {
                            request_id,
                            stream_id,
                            extent_id,
                            error_code,
                        },
                        payload,
                    ))
                } else if flags & FLAG_RESPONSE != 0 {
                    Ok((
                        VariableHeader::FlushExtentResp {
                            request_id,
                            stream_id,
                            extent_id,
                        },
                        None,
                    ))
                } else {
                    let epoch = Epoch(take_u32(body, "FlushExtent.epoch")?);
                    let start_offset = take_u64(body, "FlushExtent.start_offset")?;
                    let end_offset = take_u64(body, "FlushExtent.end_offset")?;
                    Ok((
                        VariableHeader::FlushExtent {
                            request_id,
                            stream_id,
                            extent_id,
                            epoch,
                            start_offset,
                            end_offset,
                        },
                        None,
                    ))
                }
            }
        }
    }

    /// Read the payload section from the body: `[payload_len:u32][payload:bytes]`.
    fn read_payload(body: &mut BytesMut) -> Result<Option<Bytes>, StorageError> {
        let payload_len = take_u32(body, "payload_len")? as usize;
        if payload_len == 0 {
            return Ok(None);
        }
        let bytes = take_bytes(body, payload_len, "payload")?;
        Ok(Some(bytes))
    }
}

mod cluster_and_admin;
mod data_and_seal;
mod helpers;

use bytes::{Buf, BytesMut};
use common::errors::{InvalidFrameSnafu, StorageError};
use common::types::{
    FLAG_RESPONSE, FLAG_RESPONSE_ERROR, FLAG_SYSTEM_TICK, FRAME_LENGTH_FIELD_LEN,
    METADATA_LENGTH_FIELD_LEN, PROTOCOL_VERSION,
};

use super::{FixedHeader, Frame, MAX_FRAME_BODY_LEN, VariableHeader};
use crate::fb::lake_stream::rpc as fb;

impl Frame {
    /// Decode a length-field FlatBuffers frame from `src`:
    ///
    /// `[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`
    ///
    /// Returns `Ok(None)` when more bytes are needed. Enforces [`MAX_FRAME_BODY_LEN`]
    /// before reserving memory, verifies the FlatBuffers payload with `flatbuffers::root`,
    /// and slices the trailing binary bulk payload zero-copy into `Option<Bytes>`.
    pub fn decode(src: &mut BytesMut) -> Result<Option<Frame>, StorageError> {
        if src.len() < FRAME_LENGTH_FIELD_LEN {
            return Ok(None);
        }

        let frame_len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
        if frame_len < METADATA_LENGTH_FIELD_LEN {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "frame_length {frame_len} is smaller than metadata_length field ({METADATA_LENGTH_FIELD_LEN})"
                ),
            }
            .build());
        }
        if frame_len > MAX_FRAME_BODY_LEN {
            return Err(InvalidFrameSnafu {
                message: format!("frame_length {frame_len} exceeds maximum {MAX_FRAME_BODY_LEN}"),
            }
            .build());
        }

        let total_len = FRAME_LENGTH_FIELD_LEN + frame_len;
        if src.len() < total_len {
            src.reserve(total_len - src.len());
            return Ok(None);
        }

        // Read metadata_length and decode FlatBuffers metadata directly in-place
        // from `&src[..]` so frames without a bulk payload (AppendAck, Watermark, etc.)
        // perform zero `BytesMut::split_to` refcount splits.
        let metadata_len = u32::from_be_bytes([
            src[FRAME_LENGTH_FIELD_LEN],
            src[FRAME_LENGTH_FIELD_LEN + 1],
            src[FRAME_LENGTH_FIELD_LEN + 2],
            src[FRAME_LENGTH_FIELD_LEN + 3],
        ]) as usize;
        let max_metadata_len = frame_len - METADATA_LENGTH_FIELD_LEN;
        if metadata_len == 0 || metadata_len > max_metadata_len {
            src.advance(total_len);
            return Err(InvalidFrameSnafu {
                message: format!(
                    "invalid metadata_length {metadata_len} for remaining frame bytes {max_metadata_len}"
                ),
            }
            .build());
        }

        let meta_start = FRAME_LENGTH_FIELD_LEN + METADATA_LENGTH_FIELD_LEN;
        let meta_end = meta_start + metadata_len;
        let bulk_len = total_len - meta_end;

        let (variable_header, opcode, flags, error_message, writer_token) = {
            let metadata_slice = &src[meta_start..meta_end];
            if !fb::frame_metadata_buffer_has_identifier(metadata_slice) {
                src.advance(total_len);
                return Err(InvalidFrameSnafu {
                    message: "invalid FlatBuffers frame identifier (expected LSTR)",
                }
                .build());
            }

            let meta = fb::root_as_frame_metadata(metadata_slice).map_err(|e| {
                InvalidFrameSnafu {
                    message: format!("FlatBuffers verification failed: {e}"),
                }
                .build()
            })?;

            let version = meta.version();
            if version != PROTOCOL_VERSION {
                return Err(InvalidFrameSnafu {
                    message: format!("unsupported protocol version: {version}"),
                }
                .build());
            }

            let raw_flags = meta.flags();
            if raw_flags & FLAG_RESPONSE_ERROR != 0 && raw_flags & FLAG_RESPONSE != 0 {
                return Err(InvalidFrameSnafu {
                    message: format!("invalid flag combination: {raw_flags:#04x}"),
                }
                .build());
            }

            let variable_header = Self::decode_fb_message(&meta)?;
            let opcode = variable_header.opcode();
            let flags = match &variable_header {
                VariableHeader::Append { .. } => raw_flags & FLAG_SYSTEM_TICK,
                _ => 0,
            };
            let error_message = meta
                .error_message()
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let writer_token = meta.writer_token();
            (variable_header, opcode, flags, error_message, writer_token)
        };

        // Advance past frame header + FlatBuffers metadata; only split_to if bulk bytes exist.
        src.advance(meta_end);
        let payload = if bulk_len == 0 {
            None
        } else {
            // Zero-copy slice directly from the socket read buffer.
            Some(src.split_to(bulk_len).freeze())
        };

        let mut frame = Frame {
            header: FixedHeader {
                opcode,
                version: PROTOCOL_VERSION,
                flags,
            },
            variable_header,
            payload,
            error_message,
            writer_token,
        };
        // Populate canonical computed flags on FixedHeader for consistency.
        frame.header.flags = frame.flags();
        Ok(Some(frame))
    }

    fn decode_fb_message(meta: &fb::FrameMetadata<'_>) -> Result<VariableHeader, StorageError> {
        if let Some(res) = data_and_seal::decode(meta) {
            return res;
        }
        cluster_and_admin::decode(meta).unwrap()
    }
}

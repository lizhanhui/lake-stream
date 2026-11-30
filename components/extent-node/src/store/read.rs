use bytes::{BufMut, BytesMut};
use common::types::{ErrorCode, ExtentId};
use rpc::frame::{Frame, VariableHeader};

use super::ExtentNodeStore;

impl ExtentNodeStore {
    #[fastrace::trace(name = "en.read")]
    pub(crate) async fn handle_read(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();
        let extent_id = frame.extent_id();
        let offset = frame.offset();
        let count = frame.count();
        let explicit_s3_key = frame.s3_key().map(str::to_string);

        // Fast path: check in-memory extent first (drop papaya pin guard before any .await).
        let (stream_found, in_memory_result, evicted_meta) = {
            let guard = self.streams.pin();
            match guard.get(&stream_id) {
                Some(stream) => {
                    let mut res = stream.read(extent_id, offset, count);
                    // CARBON-002: On an Active extent whose Secondary is quarantined at
                    // that epoch, reading at/beyond the frozen local frontier must error
                    // instead of returning a false empty EOF `Ok(vec![])`.
                    if count > 0
                        && matches!(res, Ok(ref msgs) if msgs.is_empty())
                        && let Some((ext_epoch, start_off, is_sealed)) = stream
                            .with_extent(extent_id, |e| (e.epoch, e.start_offset.0, e.is_sealed()))
                        && !is_sealed
                        && offset.0 >= start_off
                        && self.forwarding_quarantined(stream_id, ext_epoch)
                    {
                        res = Err(common::errors::InternalSnafu {
                            message: format!(
                                "stream {stream_id}: extent {extent_id} replica is quarantined at epoch {ext_epoch}"
                            ),
                        }
                        .build());
                    }
                    let evicted = if res.is_err() {
                        stream.evicted_extent_meta(extent_id)
                    } else {
                        None
                    };
                    (true, Some(res), evicted)
                }
                None => (false, None, None),
            }
        };

        let mut from_s3 = false;
        let messages = match in_memory_result {
            Some(Ok(msgs)) => Ok(msgs),
            other => {
                // Cold path 1: stateless S3 read using explicit s3_key from the Read frame.
                // Works on any live ExtentNode even after restarts or replica replacement
                // when `stream_id` is absent from local memory.
                if let Some(ref key) = explicit_s3_key
                    && let Some(s3_client) = self.s3_client.get()
                {
                    let expected_prefix =
                        format!("{}/data/{}/", s3_client.namespace(), stream_id.0);
                    if !key.starts_with(&expected_prefix)
                        || key.contains("..")
                        || key.contains('\0')
                    {
                        return Frame::error_from_request(
                            &frame,
                            ErrorCode::InvalidOffset,
                            &format!(
                                "invalid s3_key for stream {}: must start with '{}'",
                                stream_id, expected_prefix
                            ),
                            extent_id,
                        );
                    }
                    from_s3 = true;
                    self.s3_read_cache
                        .read_extent_by_key(
                            s3_client.as_ref(),
                            key,
                            stream_id,
                            extent_id,
                            offset.0,
                            count,
                        )
                        .await
                } else if let Some(meta) = evicted_meta
                    && let Some(s3_client) = self.s3_client.get()
                {
                    // Cold path 2: fallback for direct StreamClient::read callers without s3_key.
                    from_s3 = true;
                    self.s3_read_cache
                        .read_extent(
                            s3_client.as_ref(),
                            s3_client.namespace(),
                            stream_id,
                            meta,
                            offset.0,
                            count,
                        )
                        .await
                } else if !stream_found {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::UnknownStream,
                        &format!("stream {} not found", stream_id),
                        ExtentId(0),
                    );
                } else {
                    match other {
                        Some(Err(in_mem_err)) => Err(in_mem_err),
                        _ => unreachable!(),
                    }
                }
            }
        };

        match messages {
            Ok(messages) => {
                // Cap ReadResp payload to 32 MiB (safely below MAX_FRAME_BODY_LEN = 64 MiB)
                // while always emitting at least 1 record so large multi-record reads never
                // exceed the wire limit and drop the client TCP connection (#9).
                const MAX_READ_RESP_PAYLOAD_BYTES: usize = 32 * 1024 * 1024;
                let mut emit_count = 0usize;
                let mut total_size = 0usize;
                for msg in &messages {
                    let rec_bytes = 4 + msg.len();
                    if emit_count > 0 && total_size + rec_bytes > MAX_READ_RESP_PAYLOAD_BYTES {
                        break;
                    }
                    total_size += rec_bytes;
                    emit_count += 1;
                }
                let emitted = &messages[..emit_count];
                let payload_bytes: u64 = emitted.iter().map(|m| m.len() as u64).sum();
                if from_s3 {
                    self.metrics
                        .reads_s3_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                } else {
                    self.metrics
                        .reads_memory_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                self.metrics
                    .read_bytes_total
                    .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);

                let mut payload = BytesMut::with_capacity(total_size);
                for msg in emitted {
                    payload.put_u32(msg.len() as u32);
                    payload.extend_from_slice(msg);
                }
                Frame::new(
                    VariableHeader::ReadResp {
                        request_id: frame.request_id(),
                        stream_id,
                        offset,
                        count: emitted.len() as u32,
                    },
                    Some(payload.freeze()),
                )
            }
            Err(e) => Frame::error_from_request(
                &frame,
                ErrorCode::InternalError,
                &e.to_string(),
                ExtentId(0),
            ),
        }
    }

    pub(crate) fn handle_query_offset(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();
        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::UnknownStream,
                    &format!("stream {} not found", stream_id),
                    ExtentId(0),
                );
            }
        };

        Frame::new(
            VariableHeader::QueryOffsetResp {
                request_id: frame.request_id(),
                stream_id,
                offset: stream.max_offset(),
            },
            None,
        )
    }
}

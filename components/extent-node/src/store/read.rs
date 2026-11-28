use bytes::{BufMut, Bytes, BytesMut};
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

        // Fast path: check in-memory extent first (drop papaya pin guard before any .await).
        let (in_memory_result, evicted_meta) = {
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

            let res = stream.read(extent_id, offset, count);
            let evicted = if res.is_err() {
                stream.evicted_extent_meta(extent_id)
            } else {
                None
            };
            (res, evicted)
        };

        let messages: Result<Vec<Bytes>, _> = match in_memory_result {
            Ok(msgs) => Ok(msgs),
            Err(in_mem_err) => {
                // Cold path: if the extent was flushed to S3 and evicted from memory,
                // serve the read from S3 via range requests + local LRU read cache.
                if let Some(meta) = evicted_meta
                    && let Some(s3_client) = self.s3_client.get()
                {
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
                } else {
                    Err(in_mem_err)
                }
            }
        };

        match messages {
            Ok(messages) => {
                let total_size: usize = messages.iter().map(|m| 4 + m.len()).sum();
                let mut payload = BytesMut::with_capacity(total_size);
                for msg in &messages {
                    payload.put_u32(msg.len() as u32);
                    payload.extend_from_slice(msg);
                }
                Frame::new(
                    VariableHeader::ReadResp {
                        request_id: frame.request_id(),
                        stream_id,
                        offset,
                        count: messages.len() as u32,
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

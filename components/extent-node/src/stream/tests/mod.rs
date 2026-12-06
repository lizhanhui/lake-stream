mod adaptive_and_eviction;
mod core;

use super::*;
use bytes::Bytes;
use common::config::DEFAULT_MIN_EXTENT_CAPACITY;
use common::errors::StorageError;

/// Helper: create a stream with one active extent (simulating RegisterExtent from SM).
pub(super) fn new_stream_with_extent(id: StreamId) -> Stream {
    let stream = Stream::new(id);
    stream.register_extent_simple(
        ExtentId(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
}

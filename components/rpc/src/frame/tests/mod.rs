mod discovery_and_admin;
mod framing_and_data;
mod lifecycle_and_replication;

use bytes::Bytes;
use common::types::{
    Epoch, FRAME_LENGTH_FIELD_LEN, HEADER_LEN, METADATA_LENGTH_FIELD_LEN, StreamId,
};

use super::{Frame, VariableHeader};

/// Assert the length-field FlatBuffers framing invariant:
/// `[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`
pub(super) fn assert_length_field_framing(buf: &[u8], expected_bulk: &[u8]) {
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

pub(super) fn sample_append_frame() -> Frame {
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

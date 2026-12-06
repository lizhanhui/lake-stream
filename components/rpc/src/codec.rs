use bytes::BytesMut;
use common::errors::StorageError;
use tokio_util::codec::{Decoder, Encoder};

use crate::frame::Frame;

/// Tokio codec for encoding and decoding [`Frame`]s on a TCP stream.
#[derive(Debug, Default)]
pub struct FrameCodec;

impl Decoder for FrameCodec {
    type Item = Frame;
    type Error = StorageError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, StorageError> {
        Frame::decode(src)
    }
}

impl Encoder<Frame> for FrameCodec {
    type Error = StorageError;

    fn encode(&mut self, item: Frame, dst: &mut BytesMut) -> Result<(), StorageError> {
        item.try_encode(dst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frame::VariableHeader;
    use bytes::Bytes;
    use common::types::{EntrySequence, Epoch, ExtentId, StreamId};

    #[test]
    fn codec_round_trip() {
        let mut codec = FrameCodec;
        let frame = Frame::new(
            VariableHeader::Append {
                request_id: 1,
                stream_id: StreamId(10),
                epoch: Epoch(0),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"test payload")),
        );

        let mut buf = BytesMut::new();
        Encoder::encode(&mut codec, frame.clone(), &mut buf).unwrap();

        let decoded = Decoder::decode(&mut codec, &mut buf).unwrap().unwrap();
        assert_eq!(frame, decoded);
    }

    #[test]
    fn forward_round_trip() {
        use common::types::Offset;

        let mut codec = FrameCodec;
        let frame = Frame::new(
            VariableHeader::Forward {
                stream_id: StreamId(10),
                extent_id: ExtentId(5),
                epoch: Epoch(0),
                offset: Offset(3),
                byte_pos: 42,
                offset_span: 10,
                timestamp_ms: 1_764_580_000_001,
                sequence: EntrySequence {
                    producer_id: 1001,
                    producer_epoch: 2,
                    base_sequence: 7,
                },
            },
            Some(Bytes::from_static(b"replicated payload")),
        );

        let mut buf = BytesMut::new();
        Encoder::encode(&mut codec, frame.clone(), &mut buf).unwrap();

        let decoded = Decoder::decode(&mut codec, &mut buf).unwrap().unwrap();
        assert_eq!(frame, decoded);
    }
}

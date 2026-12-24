use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::ResponseHeader;
use kafka_protocol::protocol::Encodable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

use crate::forward::INTERNAL_FORWARD_MAGIC;

/// Maximum per-read incremental reservation chunk (64 KiB) to prevent upfront OOM
/// allocations when an untrusted client advertises a huge `frame_len` (`KBC-007`).
const READ_CHUNK_RESERVE_BYTES: usize = 64 * 1024;

/// Outcome of decoding from a [`KafkaFrameReader`].
pub enum DecodedItem {
    /// Peer sent [`INTERNAL_FORWARD_MAGIC`] indicating a 1-hop broker-to-broker forwarded stream.
    ForwardedHop,
    /// Complete Kafka wire frame payload (excluding its leading 4-byte length prefix).
    Frame(Bytes),
}

/// Cancellation-safe, incremental Kafka TCP frame reader (`KBC-001`, `KBC-007`).
///
/// Owns a persistent `BytesMut` buffer outside `tokio::select!`. Socket reads use
/// `AsyncReadExt::read_buf` (which is cancellation-safe in Tokio) with bounded `<= 64 KiB`
/// reservations, so:
/// 1. Dropping a `read_more` future mid-select never loses already-received bytes.
/// 2. Advertising a 100 MiB frame header and stalling does not allocate 100 MiB upfront.
pub struct KafkaFrameReader {
    buf: BytesMut,
    max_request_bytes: usize,
    first_item: bool,
    partial_since: Option<Instant>,
}

impl KafkaFrameReader {
    pub fn new(max_request_bytes: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(8 * 1024),
            max_request_bytes,
            first_item: true,
            partial_since: None,
        }
    }

    /// Synchronously attempt to decode the next complete item already buffered in RAM.
    ///
    /// Returns `Ok(None)` when more socket bytes are needed.
    pub fn try_decode(&mut self) -> std::io::Result<Option<DecodedItem>> {
        if self.buf.len() < 4 {
            return Ok(None);
        }

        let prefix: [u8; 4] = [self.buf[0], self.buf[1], self.buf[2], self.buf[3]];
        if self.first_item && prefix == INTERNAL_FORWARD_MAGIC {
            self.buf.advance(4);
            self.first_item = false;
            self.partial_since = if self.buf.is_empty() {
                None
            } else {
                Some(Instant::now())
            };
            return Ok(Some(DecodedItem::ForwardedHop));
        }

        let frame_len = u32::from_be_bytes(prefix) as usize;
        if frame_len < 4 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("kafka frame too short: {frame_len} bytes"),
            ));
        }
        if frame_len > self.max_request_bytes {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "kafka frame length {frame_len} exceeds limit {}",
                    self.max_request_bytes
                ),
            ));
        }

        let total = 4usize.checked_add(frame_len).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "kafka frame length overflow",
            )
        })?;
        if self.buf.len() < total {
            return Ok(None);
        }

        self.buf.advance(4);
        let frame = self.buf.split_to(frame_len).freeze();
        self.first_item = false;
        self.partial_since = if self.buf.is_empty() {
            None
        } else {
            Some(Instant::now())
        };
        Ok(Some(DecodedItem::Frame(frame)))
    }

    /// Read more bytes from `reader` into the persistent buffer (100% cancellation-safe).
    ///
    /// Returns `Ok(0)` on clean EOF.
    pub async fn read_more<R: AsyncReadExt + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> std::io::Result<usize> {
        // Reserve incrementally (never pre-allocate an unverified 100 MiB frame).
        let target_reserve = if self.buf.len() >= 4 {
            let prefix = [self.buf[0], self.buf[1], self.buf[2], self.buf[3]];
            if self.first_item && prefix == INTERNAL_FORWARD_MAGIC {
                READ_CHUNK_RESERVE_BYTES
            } else {
                let frame_len = u32::from_be_bytes(prefix) as usize;
                let needed = 4usize
                    .saturating_add(frame_len)
                    .saturating_sub(self.buf.len());
                needed.clamp(4096, READ_CHUNK_RESERVE_BYTES)
            }
        } else {
            8 * 1024
        };

        if self.buf.capacity() - self.buf.len() < target_reserve {
            self.buf.reserve(target_reserve);
        }
        let n = reader.read_buf(&mut self.buf).await?;
        if n > 0 && self.partial_since.is_none() {
            self.partial_since = Some(Instant::now());
        }
        Ok(n)
    }

    /// Returns true if an incomplete frame is currently buffered.
    pub fn has_partial_bytes(&self) -> bool {
        !self.buf.is_empty()
    }

    /// Pause the partial-frame timer while server-side backpressure (`MAX_IN_FLIGHT_PER_CONN`
    /// or `in_flight_byte_sem`) temporarily suspends decoding/reading on this socket.
    pub fn pause_partial_timer(&mut self) {
        self.partial_since = None;
    }

    /// Arm the partial-frame timer if incomplete bytes are currently buffered and we are
    /// actively waiting for more client bytes.
    pub fn arm_partial_timer_if_buffered(&mut self) {
        if !self.buf.is_empty() {
            self.partial_since.get_or_insert_with(Instant::now);
        }
    }

    /// Deadline by which the currently buffered partial frame must complete (`KBC-007`).
    pub fn partial_deadline(&self, timeout: Duration) -> Option<Instant> {
        if timeout.is_zero() {
            return None;
        }
        self.partial_since.map(|since| since + timeout)
    }
}

/// Read a single length-prefixed Kafka wire frame (`[len: u32 BE][payload]`) incrementally
/// without upfront `frame_len` zeroing (`KBC-007`).
///
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_kafka_frame<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    max_request_bytes: usize,
) -> std::io::Result<Option<Bytes>> {
    let mut fr = KafkaFrameReader::new(max_request_bytes);
    fr.first_item = false;
    loop {
        if let Some(DecodedItem::Frame(frame)) = fr.try_decode()? {
            return Ok(Some(frame));
        }
        let n = fr.read_more(reader).await?;
        if n == 0 {
            if fr.has_partial_bytes() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "unexpected EOF mid-frame",
                ));
            }
            return Ok(None);
        }
    }
}

/// Write a pre-framed Kafka response buffer (`[len: u32 BE][header][body]`).
pub async fn write_kafka_frame<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    framed: &[u8],
) -> std::io::Result<()> {
    writer.write_all(framed).await?;
    writer.flush().await
}

/// Encode a Kafka response header + message body with its leading 4-byte BE length prefix.
pub fn encode_kafka_response<M: Encodable>(
    correlation_id: i32,
    resp_header_version: i16,
    api_version: i16,
    body: &M,
) -> crate::errors::Result<Bytes> {
    let header = ResponseHeader::default().with_correlation_id(correlation_id);
    let mut buf = BytesMut::with_capacity(128);
    buf.put_u32(0); // length placeholder
    header
        .encode(&mut buf, resp_header_version)
        .map_err(crate::errors::wire_codec_error)?;
    body.encode(&mut buf, api_version)
        .map_err(crate::errors::wire_codec_error)?;
    let payload_len = (buf.len() - 4) as u32;
    buf[0..4].copy_from_slice(&payload_len.to_be_bytes());
    Ok(buf.freeze())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::ApiVersionsResponse;
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::protocol::Decodable;

    #[tokio::test]
    async fn frame_roundtrip_limit_and_incremental_allocation() {
        let resp = ApiVersionsResponse::default()
            .with_error_code(0)
            .with_api_keys(vec![
                ApiVersion::default()
                    .with_api_key(18)
                    .with_min_version(0)
                    .with_max_version(3),
            ]);
        let framed = encode_kafka_response(42, 0, 3, &resp).unwrap();

        let mut slice: &[u8] = &framed;
        let mut raw = read_kafka_frame(&mut slice, 1024).await.unwrap().unwrap();
        let hdr = ResponseHeader::decode(&mut raw, 0).unwrap();
        assert_eq!(hdr.correlation_id, 42);
        let decoded = ApiVersionsResponse::decode(&mut raw, 3).unwrap();
        assert_eq!(decoded.api_keys.len(), 1);
        assert_eq!(decoded.api_keys[0].api_key, 18);

        // Clean EOF returns None
        assert!(read_kafka_frame(&mut slice, 1024).await.unwrap().is_none());

        // Oversized frame rejected
        let mut oversized: &[u8] = &framed;
        assert!(read_kafka_frame(&mut oversized, 8).await.is_err());

        // Forward magic detected on first read
        let mut with_magic = BytesMut::new();
        with_magic.extend_from_slice(&INTERNAL_FORWARD_MAGIC);
        with_magic.extend_from_slice(&framed);
        let mut mslice: &[u8] = &with_magic;
        let mut fr = KafkaFrameReader::new(1024);
        fr.read_more(&mut mslice).await.unwrap();
        assert!(matches!(
            fr.try_decode().unwrap(),
            Some(DecodedItem::ForwardedHop)
        ));
        assert!(matches!(
            fr.try_decode().unwrap(),
            Some(DecodedItem::Frame(_))
        ));

        // KBC-007: Advertising a 50 MiB frame and stalling after 16 bytes does NOT allocate 50 MiB!
        let mut slowloris = BytesMut::new();
        slowloris.put_u32(50 * 1024 * 1024);
        slowloris.extend_from_slice(&[0u8; 16]);
        let mut sslice: &[u8] = &slowloris;
        let mut fr_slow = KafkaFrameReader::new(100 * 1024 * 1024);
        fr_slow.read_more(&mut sslice).await.unwrap();
        assert!(fr_slow.try_decode().unwrap().is_none());
        assert!(fr_slow.has_partial_bytes());
        assert!(
            fr_slow.buf.capacity() <= 256 * 1024,
            "must not pre-allocate 50 MiB upfront (capacity={})",
            fr_slow.buf.capacity()
        );
    }
}

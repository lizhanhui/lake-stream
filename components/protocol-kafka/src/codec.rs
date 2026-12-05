use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::ResponseHeader;
use kafka_protocol::protocol::Encodable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::forward::INTERNAL_FORWARD_MAGIC;

/// Outcome of reading the very first 4-byte prefix on a newly accepted Kafka TCP connection.
pub enum FirstRead {
    Eof,
    /// Peer sent [`INTERNAL_FORWARD_MAGIC`] indicating a 1-hop broker-to-broker forwarded request.
    ForwardedHop,
    /// Standard Kafka client request frame.
    Frame(Bytes),
}

/// Read the first 4 bytes on a connection: detect [`INTERNAL_FORWARD_MAGIC`] for 1-hop loop
/// prevention (`KB2-002`), otherwise parse the normal length-prefixed Kafka frame.
pub async fn read_first_kafka_frame<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    max_request_bytes: usize,
) -> std::io::Result<FirstRead> {
    let mut prefix = [0u8; 4];
    match reader.read_exact(&mut prefix).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(FirstRead::Eof),
        Err(e) => return Err(e),
    }

    if prefix == INTERNAL_FORWARD_MAGIC {
        return Ok(FirstRead::ForwardedHop);
    }

    read_kafka_frame_body(reader, prefix, max_request_bytes)
        .await
        .map(FirstRead::Frame)
}

/// Read a single length-prefixed Kafka wire frame (`[len: u32 BE][payload]`).
///
/// Returns `Ok(None)` on clean EOF at a frame boundary.
pub async fn read_kafka_frame<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    max_request_bytes: usize,
) -> std::io::Result<Option<Bytes>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }

    read_kafka_frame_body(reader, len_buf, max_request_bytes)
        .await
        .map(Some)
}

async fn read_kafka_frame_body<R: AsyncReadExt + Unpin>(
    reader: &mut R,
    len_buf: [u8; 4],
    max_request_bytes: usize,
) -> std::io::Result<Bytes> {
    let frame_len = u32::from_be_bytes(len_buf) as usize;
    if frame_len < 4 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("kafka frame too short: {frame_len} bytes"),
        ));
    }
    if frame_len > max_request_bytes {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("kafka frame length {frame_len} exceeds limit {max_request_bytes}"),
        ));
    }

    let mut body = BytesMut::zeroed(frame_len);
    reader.read_exact(&mut body).await?;
    Ok(body.freeze())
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
) -> anyhow::Result<Bytes> {
    let header = ResponseHeader::default().with_correlation_id(correlation_id);
    let mut buf = BytesMut::with_capacity(128);
    buf.put_u32(0); // length placeholder
    header.encode(&mut buf, resp_header_version)?;
    body.encode(&mut buf, api_version)?;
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
    async fn frame_roundtrip_and_limit() {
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
        assert!(matches!(
            read_first_kafka_frame(&mut mslice, 1024).await.unwrap(),
            FirstRead::ForwardedHop
        ));
        assert!(read_kafka_frame(&mut mslice, 1024).await.unwrap().is_some());
    }
}

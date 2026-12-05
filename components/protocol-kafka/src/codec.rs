use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::ResponseHeader;
use kafka_protocol::protocol::Encodable;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
    Ok(Some(body.freeze()))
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
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::messages::ApiVersionsResponse;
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
    }
}

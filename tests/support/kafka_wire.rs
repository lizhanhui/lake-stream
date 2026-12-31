use std::net::SocketAddr;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::{ApiKey, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions,
    TimestampType as KafkaTimestampType,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Minimal async Kafka TCP wire client for cross-protocol Produce / Fetch verification.
pub(crate) struct RawKafkaClient {
    stream: TcpStream,
    corr_id: i32,
}

impl RawKafkaClient {
    pub(crate) async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect kafka");
        stream.set_nodelay(true).unwrap();
        Self { stream, corr_id: 1 }
    }

    pub(crate) async fn call<Req: Encodable, Resp: Decodable>(
        &mut self,
        api_key: ApiKey,
        api_version: i16,
        req: &Req,
    ) -> Resp {
        let corr = self.corr_id;
        self.corr_id += 1;

        let req_hdr_ver = api_key.request_header_version(api_version);
        let resp_hdr_ver = api_key.response_header_version(api_version);

        let hdr = RequestHeader::default()
            .with_request_api_key(api_key as i16)
            .with_request_api_version(api_version)
            .with_correlation_id(corr)
            .with_client_id(Some(StrBytes::from_static_str("mqtt-test-kafka")));

        let mut buf = BytesMut::new();
        buf.put_u32(0);
        hdr.encode(&mut buf, req_hdr_ver).unwrap();
        req.encode(&mut buf, api_version).unwrap();
        let len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());

        self.stream.write_all(&buf).await.unwrap();
        self.stream.flush().await.unwrap();

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).await.unwrap();
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_bytes = BytesMut::zeroed(resp_len);
        self.stream.read_exact(&mut resp_bytes).await.unwrap();
        let mut resp_buf = resp_bytes.freeze();

        let resp_hdr = ResponseHeader::decode(&mut resp_buf, resp_hdr_ver).unwrap();
        assert_eq!(resp_hdr.correlation_id, corr);
        Resp::decode(&mut resp_buf, api_version).unwrap()
    }
}

pub(crate) fn encode_kafka_batch(records: &[(i64, &str, &str)], compression: Compression) -> Bytes {
    let kafka_recs: Vec<Record> = records
        .iter()
        .enumerate()
        .map(|(i, (ts, k, v))| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: KafkaTimestampType::Creation,
            offset: i as i64,
            sequence: i as i32,
            timestamp: *ts,
            key: Some(Bytes::copy_from_slice(k.as_bytes())),
            value: Some(Bytes::copy_from_slice(v.as_bytes())),
            headers: IndexMap::new(),
        })
        .collect();
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        &kafka_recs,
        &RecordEncodeOptions {
            version: 2,
            compression,
        },
    )
    .unwrap();
    buf.freeze()
}

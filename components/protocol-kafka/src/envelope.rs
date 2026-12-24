//! Typed Kafka wire request/response envelopes (`KafkaRequest`, `KafkaResponse`),
//! version negotiation (`SUPPORTED_APIS`), and wire decode/encode helpers cleanly
//! separated from middleware and protocol handlers.

use std::sync::Arc;

use broker_core::security::Principal;
use bytes::Bytes;
use kafka_protocol::messages::{
    AlterConfigsRequest, AlterConfigsResponse, ApiKey, ApiVersionsResponse, CreateTopicsRequest,
    CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse, DescribeConfigsRequest,
    DescribeConfigsResponse, DescribeGroupsRequest, DescribeGroupsResponse, FetchRequest,
    FetchResponse, FindCoordinatorRequest, FindCoordinatorResponse, HeartbeatRequest,
    HeartbeatResponse, IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse,
    InitProducerIdRequest, InitProducerIdResponse, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse,
    ListOffsetsRequest, ListOffsetsResponse, MetadataRequest, MetadataResponse,
    OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse,
    ProduceRequest, ProduceResponse, RequestHeader, SyncGroupRequest, SyncGroupResponse,
};
use kafka_protocol::protocol::{Decodable, StrBytes};
use tokio::sync::oneshot;

use crate::codec::encode_kafka_response;

/// Per-connection enqueue ordering gate for pipelined `ProduceRequest`s.
///
/// Ensures pipelined idempotent batches (`max.in.flight.requests.per.connection = 5`) enter
/// `StreamClient`'s FIFO writer channel in exact TCP arrival order even across cold
/// `TopicCatalog` refreshes, releasing immediately before awaiting quorum ACKs.
pub struct ProduceEnqueueGate {
    pub wait: Option<oneshot::Receiver<()>>,
    pub release: oneshot::Sender<()>,
}

/// Complete list of Kafka API keys & version ranges advertised by `lake-broker`.
///
/// Includes `InitProducerId` (v0..v5) for out-of-the-box Kafka 3.0+/4.x idempotent producers
/// backed by native Primary `ExtentNode` sequence/epoch deduplication. Caps `Produce` at v12
/// (v13 switches to `topic_id`) and `Fetch` at v13 to match implemented fields.
pub const SUPPORTED_APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::Produce, 3, 12),
    (ApiKey::Fetch, 4, 13),
    (ApiKey::ListOffsets, 1, 9),
    (ApiKey::Metadata, 0, 12),
    (ApiKey::OffsetCommit, 2, 9),
    (ApiKey::OffsetFetch, 1, 9),
    (ApiKey::FindCoordinator, 0, 4),
    (ApiKey::JoinGroup, 0, 9),
    (ApiKey::Heartbeat, 0, 4),
    (ApiKey::LeaveGroup, 0, 5),
    (ApiKey::SyncGroup, 0, 5),
    (ApiKey::DescribeGroups, 0, 5),
    (ApiKey::ListGroups, 0, 5),
    (ApiKey::ApiVersions, 0, 4),
    (ApiKey::CreateTopics, 2, 7),
    (ApiKey::DeleteTopics, 1, 6),
    (ApiKey::InitProducerId, 0, 5),
    (ApiKey::DescribeConfigs, 1, 4),
    (ApiKey::AlterConfigs, 0, 2),
    (ApiKey::IncrementalAlterConfigs, 0, 1),
];

/// Stable metric & audit label for a Kafka [`ApiKey`].
pub fn api_key_label(api_key: ApiKey) -> &'static str {
    match api_key {
        ApiKey::Produce => "Produce",
        ApiKey::Fetch => "Fetch",
        ApiKey::ListOffsets => "ListOffsets",
        ApiKey::Metadata => "Metadata",
        ApiKey::OffsetCommit => "OffsetCommit",
        ApiKey::OffsetFetch => "OffsetFetch",
        ApiKey::FindCoordinator => "FindCoordinator",
        ApiKey::JoinGroup => "JoinGroup",
        ApiKey::Heartbeat => "Heartbeat",
        ApiKey::LeaveGroup => "LeaveGroup",
        ApiKey::SyncGroup => "SyncGroup",
        ApiKey::DescribeGroups => "DescribeGroups",
        ApiKey::ListGroups => "ListGroups",
        ApiKey::ApiVersions => "ApiVersions",
        ApiKey::CreateTopics => "CreateTopics",
        ApiKey::DeleteTopics => "DeleteTopics",
        ApiKey::InitProducerId => "InitProducerId",
        ApiKey::DescribeConfigs => "DescribeConfigs",
        ApiKey::AlterConfigs => "AlterConfigs",
        ApiKey::IncrementalAlterConfigs => "IncrementalAlterConfigs",
        _ => "Other",
    }
}

/// Decoded Kafka request passed through the `tower` middleware pipeline.
///
/// Uses zero-copy [`StrBytes`] for `client_id` and connection-shared `Arc<str>` for
/// `client_host` so passing metadata through middleware allocates zero bytes.
pub struct KafkaRequest {
    pub api_key: ApiKey,
    pub api_version: i16,
    pub correlation_id: i32,
    pub resp_hdr_ver: i16,
    pub client_id: Option<StrBytes>,
    pub client_host: Arc<str>,
    pub principal: Principal,
    pub allow_forward: bool,
    pub fetch_rotation: usize,
    pub produce_gate: Option<ProduceEnqueueGate>,
    pub raw_original: Bytes,
    pub body: KafkaRequestBody,
}

impl KafkaRequest {
    #[inline]
    pub fn api_label(&self) -> &'static str {
        api_key_label(self.api_key)
    }

    #[inline]
    pub fn client_id_str(&self) -> &str {
        self.client_id.as_deref().unwrap_or("")
    }
}

/// Typed body enum over all 20 Kafka APIs handled by `lake-broker`.
pub enum KafkaRequestBody {
    ApiVersions,
    Metadata(MetadataRequest),
    CreateTopics(CreateTopicsRequest),
    DeleteTopics(DeleteTopicsRequest),
    DescribeConfigs(DescribeConfigsRequest),
    AlterConfigs(AlterConfigsRequest),
    IncrementalAlterConfigs(IncrementalAlterConfigsRequest),
    InitProducerId(InitProducerIdRequest),
    Produce(ProduceRequest),
    Fetch(FetchRequest),
    ListOffsets(ListOffsetsRequest),
    FindCoordinator(FindCoordinatorRequest),
    JoinGroup(JoinGroupRequest),
    SyncGroup(SyncGroupRequest),
    Heartbeat(HeartbeatRequest),
    LeaveGroup(LeaveGroupRequest),
    OffsetCommit(OffsetCommitRequest),
    OffsetFetch(OffsetFetchRequest),
    DescribeGroups(DescribeGroupsRequest),
    ListGroups(ListGroupsRequest),
}

/// Typed response returned from the `tower` middleware pipeline.
pub struct KafkaResponse {
    pub correlation_id: i32,
    pub resp_hdr_ver: i16,
    pub api_version: i16,
    pub sample_error_code: i16,
    pub body: KafkaResponseBody,
}

impl KafkaResponse {
    pub fn from_body(req: &KafkaRequest, body: KafkaResponseBody) -> Self {
        let sample_error_code = body.sample_error_code(req.api_version);
        Self {
            correlation_id: req.correlation_id,
            resp_hdr_ver: req.resp_hdr_ver,
            api_version: req.api_version,
            sample_error_code,
            body,
        }
    }

    pub fn with_version(
        correlation_id: i32,
        resp_hdr_ver: i16,
        api_version: i16,
        body: KafkaResponseBody,
    ) -> Self {
        let sample_error_code = body.sample_error_code(api_version);
        Self {
            correlation_id,
            resp_hdr_ver,
            api_version,
            sample_error_code,
            body,
        }
    }

    pub fn pre_framed(req: &KafkaRequest, framed: Bytes, error_code: i16) -> Self {
        Self {
            correlation_id: req.correlation_id,
            resp_hdr_ver: req.resp_hdr_ver,
            api_version: req.api_version,
            sample_error_code: error_code,
            body: KafkaResponseBody::PreFramed(framed),
        }
    }

    pub fn none(req: &KafkaRequest) -> Self {
        Self {
            correlation_id: req.correlation_id,
            resp_hdr_ver: req.resp_hdr_ver,
            api_version: req.api_version,
            sample_error_code: 0,
            body: KafkaResponseBody::None,
        }
    }

    /// Encode this response into a length-prefixed Kafka wire frame (`None` for `Produce acks=0`).
    pub fn into_wire_bytes(self) -> crate::errors::Result<Option<Bytes>> {
        let c = self.correlation_id;
        let h = self.resp_hdr_ver;
        let v = self.api_version;
        match self.body {
            KafkaResponseBody::None => Ok(None),
            KafkaResponseBody::PreFramed(bytes) => Ok(Some(bytes)),
            KafkaResponseBody::ApiVersions(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::Metadata(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::CreateTopics(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::DeleteTopics(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::DescribeConfigs(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::AlterConfigs(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::IncrementalAlterConfigs(r) => {
                Ok(Some(encode_kafka_response(c, h, v, &r)?))
            }
            KafkaResponseBody::InitProducerId(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::Produce(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::Fetch(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::ListOffsets(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::FindCoordinator(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::JoinGroup(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::SyncGroup(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::Heartbeat(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::LeaveGroup(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::OffsetCommit(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::OffsetFetch(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::DescribeGroups(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
            KafkaResponseBody::ListGroups(r) => Ok(Some(encode_kafka_response(c, h, v, &r)?)),
        }
    }
}

/// Typed response payload enum supporting zero-reencode 1-hop forwarding (`PreFramed`) and
/// fire-and-forget `Produce` (`None`).
pub enum KafkaResponseBody {
    None,
    PreFramed(Bytes),
    ApiVersions(ApiVersionsResponse),
    Metadata(MetadataResponse),
    CreateTopics(CreateTopicsResponse),
    DeleteTopics(DeleteTopicsResponse),
    DescribeConfigs(DescribeConfigsResponse),
    AlterConfigs(AlterConfigsResponse),
    IncrementalAlterConfigs(IncrementalAlterConfigsResponse),
    InitProducerId(InitProducerIdResponse),
    Produce(ProduceResponse),
    Fetch(FetchResponse),
    ListOffsets(ListOffsetsResponse),
    FindCoordinator(FindCoordinatorResponse),
    JoinGroup(JoinGroupResponse),
    SyncGroup(SyncGroupResponse),
    Heartbeat(HeartbeatResponse),
    LeaveGroup(LeaveGroupResponse),
    OffsetCommit(OffsetCommitResponse),
    OffsetFetch(OffsetFetchResponse),
    DescribeGroups(DescribeGroupsResponse),
    ListGroups(ListGroupsResponse),
}

impl KafkaResponseBody {
    /// Extract the representative Kafka error code for centralized metrics and auditing.
    pub fn sample_error_code(&self, api_version: i16) -> i16 {
        match self {
            Self::None | Self::PreFramed(_) => 0,
            Self::ApiVersions(r) => r.error_code,
            Self::Metadata(r) => r
                .topics
                .iter()
                .map(|t| t.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::CreateTopics(r) => r
                .topics
                .iter()
                .map(|t| t.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::DeleteTopics(r) => r
                .responses
                .iter()
                .map(|t| t.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::DescribeConfigs(r) => r
                .results
                .iter()
                .map(|x| x.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::AlterConfigs(r) => r
                .responses
                .iter()
                .map(|x| x.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::IncrementalAlterConfigs(r) => r
                .responses
                .iter()
                .map(|x| x.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::InitProducerId(r) => r.error_code,
            Self::Produce(r) => r
                .responses
                .iter()
                .flat_map(|t| t.partition_responses.iter())
                .map(|p| p.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::Fetch(r) => {
                if r.error_code != 0 {
                    r.error_code
                } else {
                    r.responses
                        .iter()
                        .flat_map(|t| t.partitions.iter())
                        .map(|p| p.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0)
                }
            }
            Self::ListOffsets(r) => r
                .topics
                .iter()
                .flat_map(|t| t.partitions.iter())
                .map(|p| p.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::FindCoordinator(r) => {
                if api_version >= 4 {
                    r.coordinators
                        .iter()
                        .map(|c| c.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0)
                } else {
                    r.error_code
                }
            }
            Self::JoinGroup(r) => r.error_code,
            Self::SyncGroup(r) => r.error_code,
            Self::Heartbeat(r) => r.error_code,
            Self::LeaveGroup(r) => r.error_code,
            Self::OffsetCommit(r) => r
                .topics
                .iter()
                .flat_map(|t| t.partitions.iter())
                .map(|p| p.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::OffsetFetch(r) => {
                if api_version >= 8 {
                    r.groups
                        .iter()
                        .map(|g| g.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0)
                } else {
                    r.error_code
                }
            }
            Self::DescribeGroups(r) => r
                .groups
                .iter()
                .map(|g| g.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0),
            Self::ListGroups(r) => r.error_code,
        }
    }
}

/// Decode a raw Kafka request frame into a typed [`KafkaRequest`].
///
/// Preserves KIP-511 behavior for `ApiVersions` (allowing unsupported versions through to
/// `ApiVersions` handler with `resp_hdr_ver = 0`), while validating `(api_key, api_version)`
/// against [`SUPPORTED_APIS`] before decoding `RequestHeader` for all other APIs.
pub fn decode_kafka_request(
    mut raw: Bytes,
    client_host: Arc<str>,
    allow_forward: bool,
    fetch_rotation: usize,
    produce_gate: Option<ProduceEnqueueGate>,
) -> crate::errors::Result<KafkaRequest> {
    use crate::errors::{
        MalformedFrameSnafu, UnsupportedApiKeySnafu, UnsupportedVersionSnafu, wire_codec_error,
    };

    if raw.len() < 8 {
        return MalformedFrameSnafu {
            message: format!("kafka request shorter than 8 bytes ({} bytes)", raw.len()),
        }
        .fail();
    }

    let api_key_num = i16::from_be_bytes([raw[0], raw[1]]);
    let api_version = i16::from_be_bytes([raw[2], raw[3]]);
    let correlation_id_peek = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);

    let api_key = ApiKey::try_from(api_key_num).map_err(|_| {
        UnsupportedApiKeySnafu {
            api_key: api_key_num,
        }
        .build()
    })?;

    // KIP-511: ApiVersions must always be answered using response header v0 even when the
    // client asks for an unsupported ApiVersions version.
    if api_key == ApiKey::ApiVersions {
        return Ok(KafkaRequest {
            api_key,
            api_version,
            correlation_id: correlation_id_peek,
            resp_hdr_ver: 0,
            client_id: None,
            client_host,
            principal: Principal::anonymous(),
            allow_forward,
            fetch_rotation,
            produce_gate,
            raw_original: raw,
            body: KafkaRequestBody::ApiVersions,
        });
    }

    let version_supported = SUPPORTED_APIS
        .iter()
        .find(|&&(k, _, _)| k == api_key)
        .is_some_and(|&(_, min_v, max_v)| api_version >= min_v && api_version <= max_v);
    if !version_supported {
        return UnsupportedVersionSnafu {
            api_key,
            api_version,
        }
        .fail();
    }

    let raw_original = raw.clone();
    let req_hdr_ver = api_key.request_header_version(api_version);
    let resp_hdr_ver = api_key.response_header_version(api_version);
    let header = RequestHeader::decode(&mut raw, req_hdr_ver).map_err(wire_codec_error)?;
    let correlation_id = header.correlation_id;
    let client_id = header.client_id;

    let body = match api_key {
        ApiKey::Metadata => KafkaRequestBody::Metadata(
            MetadataRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::CreateTopics => KafkaRequestBody::CreateTopics(
            CreateTopicsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::DeleteTopics => KafkaRequestBody::DeleteTopics(
            DeleteTopicsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::DescribeConfigs => KafkaRequestBody::DescribeConfigs(
            DescribeConfigsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::AlterConfigs => KafkaRequestBody::AlterConfigs(
            AlterConfigsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::IncrementalAlterConfigs => KafkaRequestBody::IncrementalAlterConfigs(
            IncrementalAlterConfigsRequest::decode(&mut raw, api_version)
                .map_err(wire_codec_error)?,
        ),
        ApiKey::InitProducerId => KafkaRequestBody::InitProducerId(
            InitProducerIdRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::Produce => KafkaRequestBody::Produce(
            ProduceRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::Fetch => KafkaRequestBody::Fetch(
            FetchRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::ListOffsets => KafkaRequestBody::ListOffsets(
            ListOffsetsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::FindCoordinator => KafkaRequestBody::FindCoordinator(
            FindCoordinatorRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::JoinGroup => KafkaRequestBody::JoinGroup(
            JoinGroupRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::SyncGroup => KafkaRequestBody::SyncGroup(
            SyncGroupRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::Heartbeat => KafkaRequestBody::Heartbeat(
            HeartbeatRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::LeaveGroup => KafkaRequestBody::LeaveGroup(
            LeaveGroupRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::OffsetCommit => KafkaRequestBody::OffsetCommit(
            OffsetCommitRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::OffsetFetch => KafkaRequestBody::OffsetFetch(
            OffsetFetchRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::DescribeGroups => KafkaRequestBody::DescribeGroups(
            DescribeGroupsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        ApiKey::ListGroups => KafkaRequestBody::ListGroups(
            ListGroupsRequest::decode(&mut raw, api_version).map_err(wire_codec_error)?,
        ),
        other => {
            return MalformedFrameSnafu {
                message: format!("unsupported kafka api_key {other:?} v{api_version}"),
            }
            .fail();
        }
    };

    Ok(KafkaRequest {
        api_key,
        api_version,
        correlation_id,
        resp_hdr_ver,
        client_id,
        client_host,
        principal: Principal::anonymous(),
        allow_forward,
        fetch_rotation,
        produce_gate,
        raw_original,
        body,
    })
}

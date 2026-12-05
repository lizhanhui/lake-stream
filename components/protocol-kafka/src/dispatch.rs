use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use bytes::Bytes;
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, DeleteTopicsRequest, DescribeConfigsRequest,
    DescribeGroupsRequest, FetchRequest, FindCoordinatorRequest, HeartbeatRequest,
    JoinGroupRequest, LeaveGroupRequest, ListGroupsRequest, ListOffsetsRequest, MetadataRequest,
    OffsetCommitRequest, OffsetFetchRequest, ProduceRequest, RequestHeader, SyncGroupRequest,
};
use kafka_protocol::protocol::Decodable;
use log::warn;

use crate::codec::encode_kafka_response;
use crate::handlers::{admin, api_versions, fetch, groups, list_offsets, metadata, produce};

/// Complete list of Kafka API keys & version ranges advertised by `lake-broker` MVP (`KB-006`).
///
/// Explicitly omits `InitProducerId` / transactional APIs until Phase 2 adds durable
/// producer sequence deduplication (producers must configure `enable.idempotence=false`).
/// Caps `Produce` at v9 and `Fetch` at v13 to match the exact fields implemented and tested.
pub const SUPPORTED_APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::Produce, 3, 9),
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
    (ApiKey::DescribeConfigs, 1, 4),
];

fn api_key_label(api_key: ApiKey) -> &'static str {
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
        ApiKey::DescribeConfigs => "DescribeConfigs",
        _ => "Other",
    }
}

/// Decode a single Kafka request frame, route it to the matching handler, record per-API
/// latency & error-code metrics (`KB-005`), and encode its length-prefixed response
/// (`Ok(None)` when `Produce` has `acks == 0`).
#[fastrace::trace(name = "kafka.dispatch")]
pub async fn dispatch_request(
    ctx: &Arc<BrokerContext>,
    mut raw: Bytes,
    client_host: &str,
    allow_forward: bool,
) -> anyhow::Result<Option<Bytes>> {
    let started = Instant::now();
    ctx.metrics
        .kafka_requests_total
        .fetch_add(1, Ordering::Relaxed);

    if raw.len() < 8 {
        anyhow::bail!("kafka request shorter than 8 bytes ({} bytes)", raw.len());
    }

    let api_key_num = i16::from_be_bytes([raw[0], raw[1]]);
    let api_version = i16::from_be_bytes([raw[2], raw[3]]);
    let correlation_id_peek = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);

    let api_key = ApiKey::try_from(api_key_num)
        .map_err(|_| anyhow::anyhow!("unsupported kafka api_key {api_key_num}"))?;
    let label = api_key_label(api_key);

    // KIP-511 special case: ApiVersions with unsupported version MUST still be answered
    // using response header v0 and ApiVersionsResponse v0 with UNSUPPORTED_VERSION (35).
    if api_key == ApiKey::ApiVersions {
        let (resp_ver, resp) = api_versions::handle_api_versions(api_version);
        let code = resp.error_code;
        let encoded = encode_kafka_response(correlation_id_peek, 0, resp_ver, &resp)?;
        ctx.metrics
            .record_kafka_request(label, code, started.elapsed());
        return Ok(Some(encoded));
    }

    let raw_original = raw.clone();
    let req_hdr_ver = api_key.request_header_version(api_version);
    let resp_hdr_ver = api_key.response_header_version(api_version);
    let header = RequestHeader::decode(&mut raw, req_hdr_ver)?;
    let correlation_id = header.correlation_id;
    let client_id = header.client_id.as_ref().map(|s| s.as_str()).unwrap_or("");

    let (encoded, sample_error_code) = match api_key {
        ApiKey::Metadata => {
            let req = MetadataRequest::decode(&mut raw, api_version)?;
            let resp = metadata::handle_metadata(ctx, api_version, req).await;
            let code = resp
                .topics
                .iter()
                .map(|t| t.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0);
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::CreateTopics => {
            let req = CreateTopicsRequest::decode(&mut raw, api_version)?;
            let resp = admin::handle_create_topics(ctx, api_version, req).await;
            let code = resp
                .topics
                .iter()
                .map(|t| t.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0);
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::DeleteTopics => {
            let req = DeleteTopicsRequest::decode(&mut raw, api_version)?;
            let resp = admin::handle_delete_topics(ctx, api_version, req).await;
            let code = resp
                .responses
                .iter()
                .map(|t| t.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0);
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::DescribeConfigs => {
            let req = DescribeConfigsRequest::decode(&mut raw, api_version)?;
            let resp = admin::handle_describe_configs(ctx, api_version, req).await;
            let code = resp
                .results
                .iter()
                .map(|r| r.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0);
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::Produce => {
            let req = ProduceRequest::decode(&mut raw, api_version)?;
            match produce::handle_produce(ctx, api_version, req).await {
                Some(resp) => {
                    let code = resp
                        .responses
                        .iter()
                        .flat_map(|t| t.partition_responses.iter())
                        .map(|p| p.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0);
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
                None => (None, 0),
            }
        }
        ApiKey::Fetch => {
            let req = FetchRequest::decode(&mut raw, api_version)?;
            let resp = fetch::handle_fetch(ctx, api_version, req).await;
            let code = if resp.error_code != 0 {
                resp.error_code
            } else {
                resp.responses
                    .iter()
                    .flat_map(|t| t.partitions.iter())
                    .map(|p| p.error_code)
                    .find(|&c| c != 0)
                    .unwrap_or(0)
            };
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::ListOffsets => {
            let req = ListOffsetsRequest::decode(&mut raw, api_version)?;
            let resp = list_offsets::handle_list_offsets(ctx, api_version, req).await;
            let code = resp
                .topics
                .iter()
                .flat_map(|t| t.partitions.iter())
                .map(|p| p.error_code)
                .find(|&c| c != 0)
                .unwrap_or(0);
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::FindCoordinator => {
            let req = FindCoordinatorRequest::decode(&mut raw, api_version)?;
            let resp = groups::handle_find_coordinator(ctx, api_version, req).await;
            let code = if api_version >= 4 {
                resp.coordinators
                    .iter()
                    .map(|c| c.error_code)
                    .find(|&c| c != 0)
                    .unwrap_or(0)
            } else {
                resp.error_code
            };
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        ApiKey::JoinGroup => {
            let req = JoinGroupRequest::decode(&mut raw, api_version)?;
            // KB2-002: Match forward I/O timeout to rebalance/session timeout (up to 305s).
            let fwd_timeout = Duration::from_millis(
                req.rebalance_timeout_ms
                    .max(req.session_timeout_ms)
                    .clamp(5_000, 300_000) as u64
                    + 5_000,
            );
            match crate::forward::maybe_forward_group_request(
                ctx,
                api_key,
                api_version,
                resp_hdr_ver,
                req.group_id.0.as_str(),
                &raw_original,
                fwd_timeout,
                allow_forward,
            )
            .await
            {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp =
                        groups::handle_join_group(ctx, api_version, client_id, client_host, req)
                            .await;
                    let code = resp.error_code;
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::SyncGroup => {
            let req = SyncGroupRequest::decode(&mut raw, api_version)?;
            // KB2-002: SyncGroup can wait up to max_rebalance_timeout (300s) for leader assignment.
            let fwd_timeout = Duration::from_secs(305);
            match crate::forward::maybe_forward_group_request(
                ctx,
                api_key,
                api_version,
                resp_hdr_ver,
                req.group_id.0.as_str(),
                &raw_original,
                fwd_timeout,
                allow_forward,
            )
            .await
            {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp = groups::handle_sync_group(ctx, api_version, req).await;
                    let code = resp.error_code;
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::Heartbeat => {
            let req = HeartbeatRequest::decode(&mut raw, api_version)?;
            match crate::forward::maybe_forward_group_request(
                ctx,
                api_key,
                api_version,
                resp_hdr_ver,
                req.group_id.0.as_str(),
                &raw_original,
                Duration::from_secs(30),
                allow_forward,
            )
            .await
            {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp = groups::handle_heartbeat(ctx, api_version, req).await;
                    let code = resp.error_code;
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::LeaveGroup => {
            let req = LeaveGroupRequest::decode(&mut raw, api_version)?;
            match crate::forward::maybe_forward_group_request(
                ctx,
                api_key,
                api_version,
                resp_hdr_ver,
                req.group_id.0.as_str(),
                &raw_original,
                Duration::from_secs(30),
                allow_forward,
            )
            .await
            {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp = groups::handle_leave_group(ctx, api_version, req).await;
                    let code = resp.error_code;
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::OffsetCommit => {
            let req = OffsetCommitRequest::decode(&mut raw, api_version)?;
            match crate::forward::maybe_forward_group_request(
                ctx,
                api_key,
                api_version,
                resp_hdr_ver,
                req.group_id.0.as_str(),
                &raw_original,
                Duration::from_secs(30),
                allow_forward,
            )
            .await
            {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp = groups::handle_offset_commit(ctx, api_version, req).await;
                    let code = resp
                        .topics
                        .iter()
                        .flat_map(|t| t.partitions.iter())
                        .map(|p| p.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0);
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::OffsetFetch => {
            let req = OffsetFetchRequest::decode(&mut raw, api_version)?;
            let single_group = if api_version >= 8 {
                (req.groups.len() == 1).then(|| req.groups[0].group_id.0.as_str())
            } else {
                Some(req.group_id.0.as_str())
            };
            let fwd = if let Some(gid) = single_group {
                crate::forward::maybe_forward_group_request(
                    ctx,
                    api_key,
                    api_version,
                    resp_hdr_ver,
                    gid,
                    &raw_original,
                    Duration::from_secs(30),
                    allow_forward,
                )
                .await
            } else {
                crate::forward::ForwardResult::HandleLocal
            };
            match fwd {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp = groups::handle_offset_fetch(ctx, api_version, req).await;
                    let code = if api_version >= 8 {
                        resp.groups
                            .iter()
                            .map(|g| g.error_code)
                            .find(|&c| c != 0)
                            .unwrap_or(0)
                    } else {
                        resp.error_code
                    };
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::DescribeGroups => {
            let req = DescribeGroupsRequest::decode(&mut raw, api_version)?;
            let single_group = (req.groups.len() == 1).then(|| req.groups[0].0.as_str());
            let fwd = if let Some(gid) = single_group {
                crate::forward::maybe_forward_group_request(
                    ctx,
                    api_key,
                    api_version,
                    resp_hdr_ver,
                    gid,
                    &raw_original,
                    Duration::from_secs(30),
                    allow_forward,
                )
                .await
            } else {
                crate::forward::ForwardResult::HandleLocal
            };
            match fwd {
                crate::forward::ForwardResult::Forwarded { framed, error_code } => {
                    (Some(framed), error_code)
                }
                crate::forward::ForwardResult::HandleLocal
                | crate::forward::ForwardResult::ForwardFailed => {
                    let resp = groups::handle_describe_groups(ctx, api_version, req).await;
                    let code = resp
                        .groups
                        .iter()
                        .map(|g| g.error_code)
                        .find(|&c| c != 0)
                        .unwrap_or(0);
                    (
                        Some(encode_kafka_response(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            &resp,
                        )?),
                        code,
                    )
                }
            }
        }
        ApiKey::ListGroups => {
            let req = ListGroupsRequest::decode(&mut raw, api_version)?;
            let resp = groups::handle_list_groups(ctx, api_version, req).await;
            let code = resp.error_code;
            (
                Some(encode_kafka_response(
                    correlation_id,
                    resp_hdr_ver,
                    api_version,
                    &resp,
                )?),
                code,
            )
        }
        other => {
            warn!("unhandled kafka api_key={other:?} v{api_version} corr={correlation_id}");
            anyhow::bail!("unsupported kafka api_key {other:?} v{api_version}");
        }
    };

    ctx.metrics
        .record_kafka_request(label, sample_error_code, started.elapsed());
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::{ApiVersionsResponse, ResponseHeader};
    use kafka_protocol::protocol::Decodable;

    #[test]
    fn kip511_api_versions_downgrades_to_v0_on_unsupported_version() {
        let (ver, resp) = api_versions::handle_api_versions(99);
        assert_eq!(ver, 0);
        assert_eq!(resp.error_code, crate::error_codes::UNSUPPORTED_VERSION);
        assert!(!resp.api_keys.is_empty());

        let framed = encode_kafka_response(7, 0, ver, &resp).unwrap();
        let mut body = framed.slice(4..);
        let hdr = ResponseHeader::decode(&mut body, 0).unwrap();
        assert_eq!(hdr.correlation_id, 7);
        let decoded = ApiVersionsResponse::decode(&mut body, 0).unwrap();
        assert_eq!(decoded.error_code, crate::error_codes::UNSUPPORTED_VERSION);
        assert_eq!(decoded.api_keys.len(), SUPPORTED_APIS.len());
    }

    #[test]
    fn supported_api_versions_all_have_valid_header_versions() {
        for &(key, min_v, max_v) in SUPPORTED_APIS {
            for v in min_v..=max_v {
                let _ = key.request_header_version(v);
                let _ = key.response_header_version(v);
            }
        }
    }
}

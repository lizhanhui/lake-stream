use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use bytes::Bytes;
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, DeleteTopicsRequest, DescribeConfigsRequest,
    DescribeGroupsRequest, FetchRequest, FindCoordinatorRequest, HeartbeatRequest,
    InitProducerIdRequest, JoinGroupRequest, LeaveGroupRequest, ListGroupsRequest,
    ListOffsetsRequest, MetadataRequest, OffsetCommitRequest, OffsetFetchRequest, ProduceRequest,
    RequestHeader, SyncGroupRequest,
};
use kafka_protocol::protocol::Decodable;
use log::warn;
use tokio::sync::oneshot;

use crate::codec::encode_kafka_response;
use crate::handlers::{
    admin, api_versions, fetch, groups, init_producer_id, list_offsets, metadata, produce,
};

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
        ApiKey::InitProducerId => "InitProducerId",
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
    fetch_rotation: usize,
    produce_gate: Option<ProduceEnqueueGate>,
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

    // KBC-009: Validate (api_key, api_version) against SUPPORTED_APIS before decoding RequestHeader.
    let version_supported = SUPPORTED_APIS
        .iter()
        .find(|&&(k, _, _)| k == api_key)
        .is_some_and(|&(_, min_v, max_v)| api_version >= min_v && api_version <= max_v);
    if !version_supported {
        ctx.metrics.record_kafka_request(
            label,
            crate::error_codes::UNSUPPORTED_VERSION,
            started.elapsed(),
        );
        anyhow::bail!(
            "unsupported kafka version for {api_key:?}: v{api_version} (not in SUPPORTED_APIS)"
        );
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
        ApiKey::InitProducerId => {
            let req = InitProducerIdRequest::decode(&mut raw, api_version)?;
            let resp = init_producer_id::handle_init_producer_id(ctx, api_version, req).await;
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
        ApiKey::Produce => {
            let req = ProduceRequest::decode(&mut raw, api_version)?;
            match produce::handle_produce(ctx, api_version, req, produce_gate).await {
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
            let resp = fetch::handle_fetch(ctx, api_version, req, fetch_rotation).await;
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
            if api_version >= 8
                && req.groups.len() > 1
                && allow_forward
                && ctx.config.advertise_vip.is_some()
            {
                let resp =
                    fanout_batched_offset_fetch(ctx, api_version, correlation_id, client_id, req)
                        .await;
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
            } else {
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
        }
        ApiKey::DescribeGroups => {
            let req = DescribeGroupsRequest::decode(&mut raw, api_version)?;
            if req.groups.len() > 1 && allow_forward && ctx.config.advertise_vip.is_some() {
                let resp = fanout_batched_describe_groups(
                    ctx,
                    api_version,
                    correlation_id,
                    client_id,
                    req,
                )
                .await;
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
            } else {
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

/// Partition a batched VIP-mode `OffsetFetchRequest` (v8+) across rendezvous coordinator owners,
/// execute local and 1-hop forwarded sub-requests concurrently, and merge in original order (`KBC-006`).
async fn fanout_batched_offset_fetch(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    req: OffsetFetchRequest,
) -> kafka_protocol::messages::OffsetFetchResponse {
    use kafka_protocol::messages::OffsetFetchResponse;
    use kafka_protocol::messages::offset_fetch_response::OffsetFetchResponseGroup;
    use std::collections::HashMap;

    let any_remote = req.groups.iter().any(|g| {
        !ctx.registry
            .is_local_group_coordinator(g.group_id.0.as_str())
    });
    if any_remote {
        let _ = ctx.registry.refresh_now().await;
    }

    let total = req.groups.len();
    let require_stable = req.require_stable;
    let mut local_items = Vec::new();
    let mut remote_buckets: HashMap<
        (i32, String),
        Vec<(
            usize,
            kafka_protocol::messages::offset_fetch_request::OffsetFetchRequestGroup,
        )>,
    > = HashMap::new();

    for (idx, g) in req.groups.into_iter().enumerate() {
        let gid = g.group_id.0.as_str();
        if ctx.registry.is_local_group_coordinator(gid) {
            local_items.push((idx, g));
        } else {
            let owner = ctx.registry.owner_for_group(gid);
            let local = ctx.registry.local();
            if owner.broker_id == local.broker_id && owner.incarnation_id == local.incarnation_id {
                local_items.push((idx, g));
            } else {
                let addr = format!("{}:{}", owner.host, owner.kafka_port);
                remote_buckets
                    .entry((owner.broker_id, addr))
                    .or_default()
                    .push((idx, g));
            }
        }
    }

    let mut merged: Vec<Option<OffsetFetchResponseGroup>> = (0..total).map(|_| None).collect();

    if !local_items.is_empty() {
        let indices: Vec<usize> = local_items.iter().map(|(i, _)| *i).collect();
        let sub_req = OffsetFetchRequest::default()
            .with_groups(local_items.into_iter().map(|(_, g)| g).collect())
            .with_require_stable(require_stable);
        let sub_resp = groups::handle_offset_fetch(ctx, api_version, sub_req).await;
        for (idx, resp_g) in indices.into_iter().zip(sub_resp.groups) {
            merged[idx] = Some(resp_g);
        }
    }

    let remote_futs = remote_buckets.into_iter().map(|((_, addr), items)| {
        let max_bytes = ctx.config.max_request_bytes;
        let client_id = client_id.to_string();
        async move {
            let indices: Vec<usize> = items.iter().map(|(i, _)| *i).collect();
            let group_ids: Vec<_> = items.iter().map(|(_, g)| g.group_id.clone()).collect();
            let sub_req = OffsetFetchRequest::default()
                .with_groups(items.into_iter().map(|(_, g)| g).collect())
                .with_require_stable(require_stable);
            match crate::forward::forward_typed_sub_request::<
                    OffsetFetchRequest,
                    OffsetFetchResponse,
                >(
                    &addr,
                    ApiKey::OffsetFetch,
                    api_version,
                    correlation_id,
                    &client_id,
                    &sub_req,
                    max_bytes,
                    Duration::from_secs(30),
                )
                .await
                {
                    Ok(sub_resp) if sub_resp.groups.len() == indices.len() => {
                        indices.into_iter().zip(sub_resp.groups).collect::<Vec<_>>()
                    }
                    _ => indices
                        .into_iter()
                        .zip(group_ids)
                        .map(|(idx, gid)| {
                            (
                                idx,
                                OffsetFetchResponseGroup::default()
                                    .with_group_id(gid)
                                    .with_error_code(crate::error_codes::NOT_COORDINATOR),
                            )
                        })
                        .collect(),
                }
        }
    });

    for batch in futures_util::future::join_all(remote_futs).await {
        for (idx, resp_g) in batch {
            merged[idx] = Some(resp_g);
        }
    }

    OffsetFetchResponse::default()
        .with_throttle_time_ms(0)
        .with_groups(merged.into_iter().flatten().collect())
}

/// Partition a batched VIP-mode `DescribeGroupsRequest` across rendezvous coordinator owners,
/// execute local and 1-hop forwarded sub-requests concurrently, and merge in original order (`KBC-006`).
async fn fanout_batched_describe_groups(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    req: DescribeGroupsRequest,
) -> kafka_protocol::messages::DescribeGroupsResponse {
    use kafka_protocol::messages::DescribeGroupsResponse;
    use kafka_protocol::messages::describe_groups_response::DescribedGroup;
    use kafka_protocol::protocol::StrBytes;
    use std::collections::HashMap;

    let any_remote = req
        .groups
        .iter()
        .any(|g| !ctx.registry.is_local_group_coordinator(g.0.as_str()));
    if any_remote {
        let _ = ctx.registry.refresh_now().await;
    }

    let total = req.groups.len();
    let include_auth = req.include_authorized_operations;
    let mut local_items = Vec::new();
    let mut remote_buckets: HashMap<
        (i32, String),
        Vec<(usize, kafka_protocol::messages::GroupId)>,
    > = HashMap::new();

    for (idx, gid) in req.groups.into_iter().enumerate() {
        if ctx.registry.is_local_group_coordinator(gid.0.as_str()) {
            local_items.push((idx, gid));
        } else {
            let owner = ctx.registry.owner_for_group(gid.0.as_str());
            let local = ctx.registry.local();
            if owner.broker_id == local.broker_id && owner.incarnation_id == local.incarnation_id {
                local_items.push((idx, gid));
            } else {
                let addr = format!("{}:{}", owner.host, owner.kafka_port);
                remote_buckets
                    .entry((owner.broker_id, addr))
                    .or_default()
                    .push((idx, gid));
            }
        }
    }

    let mut merged: Vec<Option<DescribedGroup>> = (0..total).map(|_| None).collect();

    if !local_items.is_empty() {
        let indices: Vec<usize> = local_items.iter().map(|(i, _)| *i).collect();
        let sub_req = DescribeGroupsRequest::default()
            .with_groups(local_items.into_iter().map(|(_, g)| g).collect())
            .with_include_authorized_operations(include_auth);
        let sub_resp = groups::handle_describe_groups(ctx, api_version, sub_req).await;
        for (idx, resp_g) in indices.into_iter().zip(sub_resp.groups) {
            merged[idx] = Some(resp_g);
        }
    }

    let remote_futs = remote_buckets.into_iter().map(|((_, addr), items)| {
        let max_bytes = ctx.config.max_request_bytes;
        let client_id = client_id.to_string();
        async move {
            let indices: Vec<usize> = items.iter().map(|(i, _)| *i).collect();
            let gids: Vec<_> = items.iter().map(|(_, g)| g.clone()).collect();
            let sub_req = DescribeGroupsRequest::default()
                .with_groups(gids.clone())
                .with_include_authorized_operations(include_auth);
            match crate::forward::forward_typed_sub_request::<
                DescribeGroupsRequest,
                DescribeGroupsResponse,
            >(
                &addr,
                ApiKey::DescribeGroups,
                api_version,
                correlation_id,
                &client_id,
                &sub_req,
                max_bytes,
                Duration::from_secs(30),
            )
            .await
            {
                Ok(sub_resp) if sub_resp.groups.len() == indices.len() => {
                    indices.into_iter().zip(sub_resp.groups).collect::<Vec<_>>()
                }
                _ => indices
                    .into_iter()
                    .zip(gids)
                    .map(|(idx, gid)| {
                        let mut dg = DescribedGroup::default()
                            .with_error_code(crate::error_codes::NOT_COORDINATOR)
                            .with_group_id(gid)
                            .with_group_state(StrBytes::from_static_str("Dead"));
                        if api_version >= 3 {
                            dg = dg.with_authorized_operations(-2147483648);
                        }
                        (idx, dg)
                    })
                    .collect(),
            }
        }
    });

    for batch in futures_util::future::join_all(remote_futs).await {
        for (idx, resp_g) in batch {
            merged[idx] = Some(resp_g);
        }
    }

    let mut resp =
        DescribeGroupsResponse::default().with_groups(merged.into_iter().flatten().collect());
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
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

    #[test]
    fn init_producer_id_and_produce_wire_versions_round_trip() {
        use kafka_protocol::messages::{
            InitProducerIdResponse, ProduceResponse, ProducerId, TopicName,
            produce_response::{PartitionProduceResponse, TopicProduceResponse},
        };
        use kafka_protocol::protocol::{Encodable, StrBytes};

        for v in 0..=5i16 {
            let req = InitProducerIdRequest::default()
                .with_transactional_id(None)
                .with_transaction_timeout_ms(i32::MAX);
            let mut req_buf = bytes::BytesMut::new();
            req.encode(&mut req_buf, v).unwrap();
            let decoded_req = InitProducerIdRequest::decode(&mut req_buf.freeze(), v).unwrap();
            assert_eq!(decoded_req.transactional_id, None);

            let resp = InitProducerIdResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(0)
                .with_producer_id(ProducerId(1000))
                .with_producer_epoch(0);
            let framed = encode_kafka_response(
                11,
                ApiKey::InitProducerId.response_header_version(v),
                v,
                &resp,
            )
            .unwrap();
            let mut body = framed.slice(4..);
            let hdr = ResponseHeader::decode(
                &mut body,
                ApiKey::InitProducerId.response_header_version(v),
            )
            .unwrap();
            assert_eq!(hdr.correlation_id, 11);
            let decoded = InitProducerIdResponse::decode(&mut body, v).unwrap();
            assert_eq!(decoded.producer_id, ProducerId(1000));
            assert_eq!(decoded.producer_epoch, 0);
        }

        for v in 3..=12i16 {
            let mut pr = PartitionProduceResponse::default()
                .with_index(0)
                .with_error_code(crate::error_codes::UNKNOWN_PRODUCER_ID)
                .with_base_offset(-1)
                .with_log_append_time_ms(-1);
            if v >= 5 {
                pr = pr.with_log_start_offset(42);
            }
            let resp = ProduceResponse::default()
                .with_throttle_time_ms(0)
                .with_responses(vec![
                    TopicProduceResponse::default()
                        .with_name(TopicName(StrBytes::from_static_str("t")))
                        .with_partition_responses(vec![pr]),
                ]);
            let framed =
                encode_kafka_response(22, ApiKey::Produce.response_header_version(v), v, &resp)
                    .unwrap();
            let mut body = framed.slice(4..);
            let hdr = ResponseHeader::decode(&mut body, ApiKey::Produce.response_header_version(v))
                .unwrap();
            assert_eq!(hdr.correlation_id, 22);
            let decoded = ProduceResponse::decode(&mut body, v).unwrap();
            assert_eq!(
                decoded.responses[0].partition_responses[0].error_code,
                crate::error_codes::UNKNOWN_PRODUCER_ID
            );
            if v >= 5 {
                assert_eq!(
                    decoded.responses[0].partition_responses[0].log_start_offset,
                    42
                );
            }
        }
    }
}

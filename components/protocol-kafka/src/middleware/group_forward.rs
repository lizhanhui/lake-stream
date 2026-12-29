//! VIP-mode 1-hop consumer group coordinator forwarding and multi-group fan-out layer.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use broker_core::BrokerContext;
use kafka_protocol::messages::describe_groups_response::DescribedGroup;
use kafka_protocol::messages::offset_fetch_response::OffsetFetchResponseGroup;
use kafka_protocol::messages::{
    ApiKey, DescribeGroupsRequest, DescribeGroupsResponse, GroupId, OffsetFetchRequest,
    OffsetFetchResponse,
};
use kafka_protocol::protocol::StrBytes;
use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse, KafkaResponseBody};
use crate::error_codes;
use crate::forward::{
    ForwardResult, ForwardSubRequestTarget, GroupForwardRequest, forward_typed_sub_request,
    maybe_forward_group_request,
};
use crate::handlers::groups;

/// Tower [`Layer`] transparently forwarding consumer-group requests to the rendezvous
/// coordinator owner in VIP/NLB deployments (1-hop capped, plus multi-group fan-out for
/// batched `OffsetFetch` v8+ and `DescribeGroups`).
#[derive(Clone)]
pub struct GroupForwardLayer {
    ctx: Arc<BrokerContext>,
}

impl GroupForwardLayer {
    pub fn new(ctx: Arc<BrokerContext>) -> Self {
        Self { ctx }
    }
}

impl<S> Layer<S> for GroupForwardLayer {
    type Service = GroupForwardService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GroupForwardService {
            inner,
            ctx: self.ctx.clone(),
        }
    }
}

#[derive(Clone)]
pub struct GroupForwardService<S> {
    inner: S,
    ctx: Arc<BrokerContext>,
}

/// Extract `(group_id, forward_io_timeout)` for single-group coordinator requests.
fn single_group_forward_target(req: &KafkaRequest) -> Option<(&str, Duration)> {
    match &req.body {
        KafkaRequestBody::JoinGroup(r) => {
            // KB2-002: Match forward I/O timeout to rebalance/session timeout (up to 305s).
            let timeout = Duration::from_millis(
                r.rebalance_timeout_ms
                    .max(r.session_timeout_ms)
                    .clamp(5_000, 300_000) as u64
                    + 5_000,
            );
            Some((r.group_id.0.as_str(), timeout))
        }
        KafkaRequestBody::SyncGroup(r) => {
            // KB2-002: SyncGroup can wait up to max_rebalance_timeout (300s) for leader assignment.
            Some((r.group_id.0.as_str(), Duration::from_secs(305)))
        }
        KafkaRequestBody::Heartbeat(r) => Some((r.group_id.0.as_str(), Duration::from_secs(30))),
        KafkaRequestBody::LeaveGroup(r) => Some((r.group_id.0.as_str(), Duration::from_secs(30))),
        KafkaRequestBody::OffsetCommit(r) => Some((r.group_id.0.as_str(), Duration::from_secs(30))),
        KafkaRequestBody::OffsetFetch(r) => {
            if req.api_version >= 8 {
                (r.groups.len() == 1)
                    .then(|| (r.groups[0].group_id.0.as_str(), Duration::from_secs(30)))
            } else {
                Some((r.group_id.0.as_str(), Duration::from_secs(30)))
            }
        }
        KafkaRequestBody::DescribeGroups(r) => {
            (r.groups.len() == 1).then(|| (r.groups[0].0.as_str(), Duration::from_secs(30)))
        }
        _ => None,
    }
}

#[inline]
fn is_group_forwardable(req: &KafkaRequest) -> bool {
    matches!(
        req.body,
        KafkaRequestBody::JoinGroup(_)
            | KafkaRequestBody::SyncGroup(_)
            | KafkaRequestBody::Heartbeat(_)
            | KafkaRequestBody::LeaveGroup(_)
            | KafkaRequestBody::OffsetCommit(_)
            | KafkaRequestBody::OffsetFetch(_)
            | KafkaRequestBody::DescribeGroups(_)
    )
}

pin_project! {
    #[project = GroupForwardFutureProj]
    pub enum GroupForwardFuture<F> {
        PassThrough { #[pin] fut: F },
        Async { #[pin] fut: Pin<Box<dyn Future<Output = Result<KafkaResponse, crate::errors::KafkaError>> + Send>> },
    }
}

impl<F> Future for GroupForwardFuture<F>
where
    F: Future<Output = Result<KafkaResponse, crate::errors::KafkaError>>,
{
    type Output = Result<KafkaResponse, crate::errors::KafkaError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            GroupForwardFutureProj::PassThrough { fut } => fut.poll(cx),
            GroupForwardFutureProj::Async { fut } => fut.poll(cx),
        }
    }
}

impl<S> Service<KafkaRequest> for GroupForwardService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = crate::errors::KafkaError>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = KafkaResponse;
    type Error = crate::errors::KafkaError;
    type Future = GroupForwardFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        if !req.allow_forward
            || self.ctx.config.advertise_vip.is_none()
            || !is_group_forwardable(&req)
        {
            return GroupForwardFuture::PassThrough {
                fut: self.inner.call(req),
            };
        }

        let ctx = self.ctx.clone();
        let mut inner = self.inner.clone();

        GroupForwardFuture::Async {
            fut: Box::pin(async move {
                // Multi-group VIP fan-out for batched OffsetFetch (v8+) and DescribeGroups.
                match &req.body {
                    KafkaRequestBody::OffsetFetch(r)
                        if req.api_version >= 8 && r.groups.len() > 1 =>
                    {
                        let api_version = req.api_version;
                        let correlation_id = req.correlation_id;
                        let resp_hdr_ver = req.resp_hdr_ver;
                        let client_id = req.client_id;
                        let KafkaRequestBody::OffsetFetch(of_req) = req.body else {
                            unreachable!()
                        };
                        let resp = fanout_batched_offset_fetch(
                            &ctx,
                            api_version,
                            correlation_id,
                            client_id.as_deref().unwrap_or(""),
                            of_req,
                        )
                        .await;
                        return Ok(KafkaResponse::with_version(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            KafkaResponseBody::OffsetFetch(resp),
                        ));
                    }
                    KafkaRequestBody::DescribeGroups(r) if r.groups.len() > 1 => {
                        let api_version = req.api_version;
                        let correlation_id = req.correlation_id;
                        let resp_hdr_ver = req.resp_hdr_ver;
                        let client_id = req.client_id;
                        let KafkaRequestBody::DescribeGroups(dg_req) = req.body else {
                            unreachable!()
                        };
                        let resp = fanout_batched_describe_groups(
                            &ctx,
                            api_version,
                            correlation_id,
                            client_id.as_deref().unwrap_or(""),
                            dg_req,
                        )
                        .await;
                        return Ok(KafkaResponse::with_version(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            KafkaResponseBody::DescribeGroups(resp),
                        ));
                    }
                    _ => {}
                }

                // Single-group zero-reencode 1-hop raw forwarding (when body was not mutated by AuthzLayer).
                if !req.raw_original.is_empty()
                    && let Some((group_id, io_timeout)) = single_group_forward_target(&req)
                    && let ForwardResult::Forwarded { framed, error_code } =
                        maybe_forward_group_request(
                            &ctx,
                            GroupForwardRequest {
                                api_key: req.api_key,
                                api_version: req.api_version,
                                resp_hdr_ver: req.resp_hdr_ver,
                                group_id,
                                raw_request: &req.raw_original,
                                io_timeout,
                                allow_forward: req.allow_forward,
                            },
                        )
                        .await
                {
                    return Ok(KafkaResponse::pre_framed(&req, framed, error_code));
                }

                inner.call(req).await
            }),
        }
    }
}

/// Partition a batched VIP-mode `OffsetFetchRequest` (v8+) across rendezvous coordinator owners,
/// execute local and 1-hop forwarded sub-requests concurrently, and merge in original order (`KBC-006`).
async fn fanout_batched_offset_fetch(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    req: OffsetFetchRequest,
) -> OffsetFetchResponse {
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
            match forward_typed_sub_request::<OffsetFetchRequest, OffsetFetchResponse>(
                ForwardSubRequestTarget {
                    target_addr: &addr,
                    api_key: ApiKey::OffsetFetch,
                    api_version,
                    correlation_id,
                    client_id: &client_id,
                    max_frame_bytes: max_bytes,
                    io_timeout: Duration::from_secs(30),
                },
                &sub_req,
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
                                .with_error_code(error_codes::NOT_COORDINATOR),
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
) -> DescribeGroupsResponse {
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
    let mut remote_buckets: HashMap<(i32, String), Vec<(usize, GroupId)>> = HashMap::new();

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
            match forward_typed_sub_request::<DescribeGroupsRequest, DescribeGroupsResponse>(
                ForwardSubRequestTarget {
                    target_addr: &addr,
                    api_key: ApiKey::DescribeGroups,
                    api_version,
                    correlation_id,
                    client_id: &client_id,
                    max_frame_bytes: max_bytes,
                    io_timeout: Duration::from_secs(30),
                },
                &sub_req,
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
                            .with_error_code(error_codes::NOT_COORDINATOR)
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

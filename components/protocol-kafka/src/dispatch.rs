//! Inner Kafka `tower::Service` routing decoded [`KafkaRequest`]s to protocol handlers.
//!
//! Cross-cutting concerns (tracing, latency/error metrics, authentication, auditing,
//! authorization, and VIP group coordinator forwarding) live in [`crate::middleware`].

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use broker_core::BrokerContext;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse, KafkaResponseBody};
use crate::handlers::{
    admin, api_versions, fetch, groups, init_producer_id, list_offsets, metadata, produce,
};

pub use crate::envelope::{ProduceEnqueueGate, SUPPORTED_APIS, api_key_label};

/// Terminal `tower::Service` dispatching each [`KafkaRequestBody`] to its protocol handler.
#[derive(Clone)]
pub struct KafkaRouterService {
    ctx: Arc<BrokerContext>,
}

impl KafkaRouterService {
    pub fn new(ctx: Arc<BrokerContext>) -> Self {
        Self { ctx }
    }
}

impl Service<KafkaRequest> for KafkaRouterService {
    type Response = KafkaResponse;
    type Error = crate::errors::KafkaError;
    type Future =
        Pin<Box<dyn Future<Output = Result<KafkaResponse, crate::errors::KafkaError>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        let ctx = self.ctx.clone();
        Box::pin(async move {
            let correlation_id = req.correlation_id;
            let resp_hdr_ver = req.resp_hdr_ver;
            let api_version = req.api_version;
            let client_id = req.client_id;
            let client_host = req.client_host;
            let fetch_rotation = req.fetch_rotation;
            let produce_gate = req.produce_gate;

            match req.body {
                KafkaRequestBody::ApiVersions => {
                    let (resp_ver, resp) = api_versions::handle_api_versions(api_version);
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        0,
                        resp_ver,
                        KafkaResponseBody::ApiVersions(resp),
                    ))
                }
                KafkaRequestBody::Metadata(r) => {
                    let resp = metadata::handle_metadata(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::Metadata(resp),
                    ))
                }
                KafkaRequestBody::CreateTopics(r) => {
                    let resp = admin::handle_create_topics(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::CreateTopics(resp),
                    ))
                }
                KafkaRequestBody::DeleteTopics(r) => {
                    let resp = admin::handle_delete_topics(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::DeleteTopics(resp),
                    ))
                }
                KafkaRequestBody::DescribeConfigs(r) => {
                    let resp = admin::handle_describe_configs(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::DescribeConfigs(resp),
                    ))
                }
                KafkaRequestBody::AlterConfigs(r) => {
                    let resp = admin::handle_alter_configs(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::AlterConfigs(resp),
                    ))
                }
                KafkaRequestBody::IncrementalAlterConfigs(r) => {
                    let resp = admin::handle_incremental_alter_configs(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::IncrementalAlterConfigs(resp),
                    ))
                }
                KafkaRequestBody::InitProducerId(r) => {
                    let resp =
                        init_producer_id::handle_init_producer_id(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::InitProducerId(resp),
                    ))
                }
                KafkaRequestBody::Produce(r) => {
                    match produce::handle_produce(&ctx, api_version, r, produce_gate).await {
                        Some(resp) => Ok(KafkaResponse::with_version(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            KafkaResponseBody::Produce(resp),
                        )),
                        None => Ok(KafkaResponse::with_version(
                            correlation_id,
                            resp_hdr_ver,
                            api_version,
                            KafkaResponseBody::None,
                        )),
                    }
                }
                KafkaRequestBody::Fetch(r) => {
                    let resp = fetch::handle_fetch(&ctx, api_version, r, fetch_rotation).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::Fetch(resp),
                    ))
                }
                KafkaRequestBody::ListOffsets(r) => {
                    let resp = list_offsets::handle_list_offsets(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::ListOffsets(resp),
                    ))
                }
                KafkaRequestBody::FindCoordinator(r) => {
                    let resp = groups::handle_find_coordinator(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::FindCoordinator(resp),
                    ))
                }
                KafkaRequestBody::JoinGroup(r) => {
                    let resp = groups::handle_join_group(
                        &ctx,
                        api_version,
                        client_id.as_deref().unwrap_or(""),
                        &client_host,
                        r,
                    )
                    .await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::JoinGroup(resp),
                    ))
                }
                KafkaRequestBody::SyncGroup(r) => {
                    let resp = groups::handle_sync_group(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::SyncGroup(resp),
                    ))
                }
                KafkaRequestBody::Heartbeat(r) => {
                    let resp = groups::handle_heartbeat(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::Heartbeat(resp),
                    ))
                }
                KafkaRequestBody::LeaveGroup(r) => {
                    let resp = groups::handle_leave_group(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::LeaveGroup(resp),
                    ))
                }
                KafkaRequestBody::OffsetCommit(r) => {
                    let resp = groups::handle_offset_commit(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::OffsetCommit(resp),
                    ))
                }
                KafkaRequestBody::OffsetFetch(r) => {
                    let resp = groups::handle_offset_fetch(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::OffsetFetch(resp),
                    ))
                }
                KafkaRequestBody::DescribeGroups(r) => {
                    let resp = groups::handle_describe_groups(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::DescribeGroups(resp),
                    ))
                }
                KafkaRequestBody::ListGroups(r) => {
                    let resp = groups::handle_list_groups(&ctx, api_version, r).await;
                    Ok(KafkaResponse::with_version(
                        correlation_id,
                        resp_hdr_ver,
                        api_version,
                        KafkaResponseBody::ListGroups(resp),
                    ))
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;

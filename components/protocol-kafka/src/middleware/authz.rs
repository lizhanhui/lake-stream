//! Authorization (`AuthzLayer` / `AuthzService`) tower middleware enforcing unified
//! cross-protocol ACLs for Kafka requests.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use broker_core::BrokerContext;
use broker_core::catalog::TopicCatalog;
use broker_core::security::{AclOperation, AclResource, Authorizer, Principal};
use kafka_protocol::messages::{
    AlterConfigsResponse, ApiKey, CreateTopicsResponse, DeleteTopicsResponse,
    DescribeConfigsResponse, DescribeGroupsResponse, FetchResponse,
    IncrementalAlterConfigsResponse, ListOffsetsResponse, MetadataResponse, OffsetCommitResponse,
    OffsetFetchResponse, ProduceResponse,
};
use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;
use uuid::Uuid;

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse, KafkaResponseBody};
use crate::error_codes;

use super::auth_deny::{
    denied_alter_config, denied_create_topic, denied_delete_topic, denied_describe_config,
    denied_describe_group, denied_fetch_topic, denied_inc_alter_config, denied_list_offsets_topic,
    denied_metadata_topic, denied_offset_commit_topic, denied_offset_fetch_group,
    denied_produce_topic, deny_entire_request,
};

const RESOURCE_TYPE_TOPIC: i8 = 2;

/// Tower [`Layer`] enforcing unified cross-protocol ACLs via [`Authorizer`].
///
/// Single-resource APIs short-circuit with Kafka spec error codes (`30` / `31`); multi-resource
/// APIs filter denied topics/groups before invoking the inner service and merge per-resource
/// error codes (`29` / `30` / `31`) back in original request order.
#[derive(Clone)]
pub struct AuthzLayer {
    authorizer: Arc<dyn Authorizer>,
    catalog: Option<Arc<TopicCatalog>>,
}

impl AuthzLayer {
    pub fn new(ctx: Arc<BrokerContext>) -> Self {
        Self {
            authorizer: ctx.security.authorizer.clone(),
            catalog: Some(ctx.catalog.clone()),
        }
    }

    /// Lightweight constructor for isolated unit tests without a MySQL-backed [`TopicCatalog`].
    pub fn with_authorizer(authorizer: Arc<dyn Authorizer>) -> Self {
        Self {
            authorizer,
            catalog: None,
        }
    }
}

impl<S> Layer<S> for AuthzLayer {
    type Service = AuthzService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        AuthzService {
            inner,
            authorizer: self.authorizer.clone(),
            catalog: self.catalog.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AuthzService<S> {
    inner: S,
    authorizer: Arc<dyn Authorizer>,
    catalog: Option<Arc<TopicCatalog>>,
}

struct PartitionedAcl<Item, Denied> {
    total: usize,
    allowed: Vec<Item>,
    allowed_indices: Vec<usize>,
    denied: Vec<(usize, Denied)>,
}

impl<Item, Denied> PartitionedAcl<Item, Denied> {
    fn take_allowed(&mut self) -> Vec<Item> {
        std::mem::take(&mut self.allowed)
    }

    fn merge(self, allowed_resp: Vec<Denied>) -> Vec<Denied> {
        let mut slots: Vec<Option<Denied>> = (0..self.total).map(|_| None).collect();
        for (idx, item) in self.denied {
            if idx < self.total {
                slots[idx] = Some(item);
            }
        }
        for (idx, item) in self.allowed_indices.into_iter().zip(allowed_resp) {
            if idx < self.total {
                slots[idx] = Some(item);
            }
        }
        slots.into_iter().flatten().collect()
    }
}

async fn partition_by_acl<Item, Denied, Check, MakeDenied>(
    authz: &dyn Authorizer,
    principal: &Principal,
    items: Vec<Item>,
    mut check: Check,
    mut make_denied: MakeDenied,
) -> PartitionedAcl<Item, Denied>
where
    Check: FnMut(&Item) -> Option<(AclOperation, AclResource, i16)>,
    MakeDenied: FnMut(Item, i16) -> Denied,
{
    let total = items.len();
    let mut allowed = Vec::with_capacity(total);
    let mut allowed_indices = Vec::with_capacity(total);
    let mut denied = Vec::new();
    for (idx, item) in items.into_iter().enumerate() {
        let verdict = match check(&item) {
            Some((op, res, err_code)) => {
                if authz.authorize(principal, op, &res).await.is_allowed() {
                    Ok(())
                } else {
                    Err(err_code)
                }
            }
            None => Ok(()),
        };
        match verdict {
            Ok(()) => {
                allowed_indices.push(idx);
                allowed.push(item);
            }
            Err(code) => denied.push((idx, make_denied(item, code))),
        }
    }
    PartitionedAcl {
        total,
        allowed,
        allowed_indices,
        denied,
    }
}

fn config_acl_resource(resource_type: i8, resource_name: &str) -> (AclResource, i16) {
    if resource_type == RESOURCE_TYPE_TOPIC {
        (
            AclResource::kafka_topic(resource_name),
            error_codes::TOPIC_AUTHORIZATION_FAILED,
        )
    } else {
        (
            AclResource::Cluster,
            error_codes::CLUSTER_AUTHORIZATION_FAILED,
        )
    }
}

/// Evaluate single-resource ACL for APIs that short-circuit atomically on denial.
fn single_resource_acl(req: &KafkaRequest) -> Option<(AclOperation, AclResource, i16)> {
    match &req.body {
        KafkaRequestBody::InitProducerId(_) => Some((
            AclOperation::Write,
            AclResource::Cluster,
            error_codes::CLUSTER_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::ListGroups(_) => Some((
            AclOperation::Describe,
            AclResource::Cluster,
            error_codes::CLUSTER_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::JoinGroup(r) => Some((
            AclOperation::Read,
            AclResource::group(r.group_id.0.as_str()),
            error_codes::GROUP_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::SyncGroup(r) => Some((
            AclOperation::Read,
            AclResource::group(r.group_id.0.as_str()),
            error_codes::GROUP_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::Heartbeat(r) => Some((
            AclOperation::Read,
            AclResource::group(r.group_id.0.as_str()),
            error_codes::GROUP_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::LeaveGroup(r) => Some((
            AclOperation::Read,
            AclResource::group(r.group_id.0.as_str()),
            error_codes::GROUP_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::OffsetFetch(r) if req.api_version < 8 => Some((
            AclOperation::Describe,
            AclResource::group(r.group_id.0.as_str()),
            error_codes::GROUP_AUTHORIZATION_FAILED,
        )),
        KafkaRequestBody::FindCoordinator(r) => {
            if r.key_type == 0 && !r.key.is_empty() {
                Some((
                    AclOperation::Describe,
                    AclResource::group(r.key.as_str()),
                    error_codes::GROUP_AUTHORIZATION_FAILED,
                ))
            } else if r.key_type == 0 && r.coordinator_keys.len() == 1 {
                Some((
                    AclOperation::Describe,
                    AclResource::group(r.coordinator_keys[0].as_str()),
                    error_codes::GROUP_AUTHORIZATION_FAILED,
                ))
            } else {
                Some((
                    AclOperation::Describe,
                    AclResource::Cluster,
                    error_codes::CLUSTER_AUTHORIZATION_FAILED,
                ))
            }
        }
        _ => None,
    }
}

pin_project! {
    #[project = AuthzFutureProj]
    pub enum AuthzFuture<F> {
        PassThrough { #[pin] fut: F },
        Async { #[pin] fut: Pin<Box<dyn Future<Output = Result<KafkaResponse, crate::errors::KafkaError>> + Send>> },
    }
}

impl<F> Future for AuthzFuture<F>
where
    F: Future<Output = Result<KafkaResponse, crate::errors::KafkaError>>,
{
    type Output = Result<KafkaResponse, crate::errors::KafkaError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            AuthzFutureProj::PassThrough { fut } => fut.poll(cx),
            AuthzFutureProj::Async { fut } => fut.poll(cx),
        }
    }
}

impl<S> Service<KafkaRequest> for AuthzService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = crate::errors::KafkaError>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = KafkaResponse;
    type Error = crate::errors::KafkaError;
    type Future = AuthzFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, mut req: KafkaRequest) -> Self::Future {
        if self.authorizer.is_allow_all() || req.api_key == ApiKey::ApiVersions {
            return AuthzFuture::PassThrough {
                fut: self.inner.call(req),
            };
        }

        let authz = self.authorizer.clone();
        let catalog = self.catalog.clone();
        let mut inner = self.inner.clone();

        AuthzFuture::Async {
            fut: Box::pin(async move {
                let principal = req.principal.clone();
                let v = req.api_version;

                if let Some((op, res, code)) = single_resource_acl(&req) {
                    if !authz.authorize(&principal, op, &res).await.is_allowed() {
                        return Ok(deny_entire_request(&req, code));
                    }
                    return inner.call(req).await;
                }

                match &mut req.body {
                    KafkaRequestBody::Produce(r) => {
                        let acks = r.acks;
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.topic_data),
                            |t| {
                                Some((
                                    AclOperation::Write,
                                    AclResource::kafka_topic(t.name.0.as_str()),
                                    error_codes::TOPIC_AUTHORIZATION_FAILED,
                                ))
                            },
                            |t, c| denied_produce_topic(&t, v, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.topic_data = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(if acks == 0 {
                                KafkaResponse::none(&req)
                            } else {
                                KafkaResponse::from_body(
                                    &req,
                                    KafkaResponseBody::Produce(
                                        ProduceResponse::default()
                                            .with_throttle_time_ms(0)
                                            .with_responses(part.merge(Vec::new())),
                                    ),
                                )
                            });
                        }
                        r.topic_data = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::Produce(ref mut pr) = resp.body {
                            pr.responses = part.merge(std::mem::take(&mut pr.responses));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::Fetch(r) => {
                        let items = std::mem::take(&mut r.topics);
                        let total = items.len();
                        let mut allowed = Vec::with_capacity(total);
                        let mut allowed_indices = Vec::with_capacity(total);
                        let mut denied = Vec::new();
                        for (idx, t) in items.into_iter().enumerate() {
                            let resolved_name = if v >= 13 && t.topic_id != Uuid::nil() {
                                match &catalog {
                                    Some(cat) => cat
                                        .get_topic_by_id(t.topic_id)
                                        .await
                                        .ok()
                                        .flatten()
                                        .map(|ti| ti.name.clone()),
                                    None => None,
                                }
                            } else {
                                Some(t.topic.0.to_string())
                            };
                            let ok = match resolved_name {
                                Some(name) => authz
                                    .authorize(
                                        &principal,
                                        AclOperation::Read,
                                        &AclResource::kafka_topic(&name),
                                    )
                                    .await
                                    .is_allowed(),
                                None => true,
                            };
                            if ok {
                                allowed_indices.push(idx);
                                allowed.push(t);
                            } else {
                                denied.push((
                                    idx,
                                    denied_fetch_topic(
                                        &t,
                                        v,
                                        error_codes::TOPIC_AUTHORIZATION_FAILED,
                                    ),
                                ));
                            }
                        }
                        let mut part = PartitionedAcl {
                            total,
                            allowed,
                            allowed_indices,
                            denied,
                        };
                        if part.denied.is_empty() {
                            r.topics = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            let mut fr = FetchResponse::default()
                                .with_throttle_time_ms(0)
                                .with_responses(part.merge(Vec::new()));
                            if v >= 7 {
                                fr = fr.with_error_code(error_codes::NONE).with_session_id(0);
                            }
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::Fetch(fr),
                            ));
                        }
                        r.topics = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::Fetch(ref mut fr) = resp.body {
                            fr.responses = part.merge(std::mem::take(&mut fr.responses));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::ListOffsets(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.topics),
                            |t| {
                                Some((
                                    AclOperation::Describe,
                                    AclResource::kafka_topic(t.name.0.as_str()),
                                    error_codes::TOPIC_AUTHORIZATION_FAILED,
                                ))
                            },
                            |t, c| denied_list_offsets_topic(&t, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.topics = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::ListOffsets(
                                    ListOffsetsResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_topics(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.topics = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::ListOffsets(ref mut lr) = resp.body {
                            lr.topics = part.merge(std::mem::take(&mut lr.topics));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::Metadata(r) => {
                        let Some(req_topics) = r.topics.take() else {
                            let mut resp = inner.call(req).await?;
                            if let KafkaResponseBody::Metadata(ref mut mr) = resp.body {
                                let mut kept = Vec::with_capacity(mr.topics.len());
                                for t in std::mem::take(&mut mr.topics) {
                                    let ok = match t.name.as_ref() {
                                        Some(name) => authz
                                            .authorize(
                                                &principal,
                                                AclOperation::Describe,
                                                &AclResource::kafka_topic(name.0.as_str()),
                                            )
                                            .await
                                            .is_allowed(),
                                        None => true,
                                    };
                                    if ok {
                                        kept.push(t);
                                    }
                                }
                                mr.topics = kept;
                            }
                            return Ok(resp);
                        };
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            req_topics,
                            |t| {
                                t.name.as_ref().map(|n| {
                                    (
                                        AclOperation::Describe,
                                        AclResource::kafka_topic(n.0.as_str()),
                                        error_codes::TOPIC_AUTHORIZATION_FAILED,
                                    )
                                })
                            },
                            |t, c| denied_metadata_topic(&t, v, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.topics = Some(part.take_allowed());
                            return inner.call(req).await;
                        }
                        let all_denied = part.allowed.is_empty();
                        r.topics = Some(part.take_allowed());
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::Metadata(ref mut mr) = resp.body {
                            let ok_resps = if all_denied {
                                Vec::new()
                            } else {
                                std::mem::take(&mut mr.topics)
                            };
                            mr.topics = part.merge(ok_resps);
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        } else if all_denied {
                            return Ok(KafkaResponse::with_version(
                                resp.correlation_id,
                                resp.resp_hdr_ver,
                                resp.api_version,
                                KafkaResponseBody::Metadata(
                                    MetadataResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_topics(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::CreateTopics(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.topics),
                            |t| {
                                Some((
                                    AclOperation::Create,
                                    AclResource::kafka_topic(t.name.0.as_str()),
                                    error_codes::TOPIC_AUTHORIZATION_FAILED,
                                ))
                            },
                            |t, c| denied_create_topic(t.name, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.topics = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::CreateTopics(
                                    CreateTopicsResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_topics(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.topics = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::CreateTopics(ref mut cr) = resp.body {
                            cr.topics = part.merge(std::mem::take(&mut cr.topics));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::DeleteTopics(r) => {
                        if v >= 6 && !r.topics.is_empty() {
                            let mut part = partition_by_acl(
                                authz.as_ref(),
                                &principal,
                                std::mem::take(&mut r.topics),
                                |t| {
                                    t.name.as_ref().map(|n| {
                                        (
                                            AclOperation::Delete,
                                            AclResource::kafka_topic(n.0.as_str()),
                                            error_codes::TOPIC_AUTHORIZATION_FAILED,
                                        )
                                    })
                                },
                                |t, c| denied_delete_topic(t.name, t.topic_id, v, c),
                            )
                            .await;
                            if part.denied.is_empty() {
                                r.topics = part.take_allowed();
                                return inner.call(req).await;
                            }
                            if part.allowed.is_empty() {
                                return Ok(KafkaResponse::from_body(
                                    &req,
                                    KafkaResponseBody::DeleteTopics(
                                        DeleteTopicsResponse::default()
                                            .with_throttle_time_ms(0)
                                            .with_responses(part.merge(Vec::new())),
                                    ),
                                ));
                            }
                            r.topics = part.take_allowed();
                            let mut resp = inner.call(req).await?;
                            if let KafkaResponseBody::DeleteTopics(ref mut dr) = resp.body {
                                dr.responses = part.merge(std::mem::take(&mut dr.responses));
                                resp.sample_error_code =
                                    resp.body.sample_error_code(resp.api_version);
                            }
                            Ok(resp)
                        } else {
                            let mut part = partition_by_acl(
                                authz.as_ref(),
                                &principal,
                                std::mem::take(&mut r.topic_names),
                                |n| {
                                    Some((
                                        AclOperation::Delete,
                                        AclResource::kafka_topic(n.0.as_str()),
                                        error_codes::TOPIC_AUTHORIZATION_FAILED,
                                    ))
                                },
                                |n, c| denied_delete_topic(Some(n), Uuid::nil(), v, c),
                            )
                            .await;
                            if part.denied.is_empty() {
                                r.topic_names = part.take_allowed();
                                return inner.call(req).await;
                            }
                            if part.allowed.is_empty() {
                                return Ok(KafkaResponse::from_body(
                                    &req,
                                    KafkaResponseBody::DeleteTopics(
                                        DeleteTopicsResponse::default()
                                            .with_throttle_time_ms(0)
                                            .with_responses(part.merge(Vec::new())),
                                    ),
                                ));
                            }
                            r.topic_names = part.take_allowed();
                            let mut resp = inner.call(req).await?;
                            if let KafkaResponseBody::DeleteTopics(ref mut dr) = resp.body {
                                dr.responses = part.merge(std::mem::take(&mut dr.responses));
                                resp.sample_error_code =
                                    resp.body.sample_error_code(resp.api_version);
                            }
                            Ok(resp)
                        }
                    }

                    KafkaRequestBody::DescribeConfigs(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.resources),
                            |res| {
                                let (acl_res, code) = config_acl_resource(
                                    res.resource_type,
                                    res.resource_name.as_str(),
                                );
                                Some((AclOperation::DescribeConfigs, acl_res, code))
                            },
                            |res, c| {
                                denied_describe_config(res.resource_type, res.resource_name, c)
                            },
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.resources = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::DescribeConfigs(
                                    DescribeConfigsResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_results(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.resources = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::DescribeConfigs(ref mut dr) = resp.body {
                            dr.results = part.merge(std::mem::take(&mut dr.results));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::AlterConfigs(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.resources),
                            |res| {
                                let (acl_res, code) = config_acl_resource(
                                    res.resource_type,
                                    res.resource_name.as_str(),
                                );
                                Some((AclOperation::AlterConfigs, acl_res, code))
                            },
                            |res, c| denied_alter_config(res.resource_type, res.resource_name, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.resources = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::AlterConfigs(
                                    AlterConfigsResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_responses(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.resources = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::AlterConfigs(ref mut ar) = resp.body {
                            ar.responses = part.merge(std::mem::take(&mut ar.responses));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::IncrementalAlterConfigs(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.resources),
                            |res| {
                                let (acl_res, code) = config_acl_resource(
                                    res.resource_type,
                                    res.resource_name.as_str(),
                                );
                                Some((AclOperation::AlterConfigs, acl_res, code))
                            },
                            |res, c| {
                                denied_inc_alter_config(res.resource_type, res.resource_name, c)
                            },
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.resources = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::IncrementalAlterConfigs(
                                    IncrementalAlterConfigsResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_responses(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.resources = part.take_allowed();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::IncrementalAlterConfigs(ref mut ar) = resp.body {
                            ar.responses = part.merge(std::mem::take(&mut ar.responses));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::OffsetCommit(r) => {
                        let gid = r.group_id.0.as_str();
                        if !authz
                            .authorize(&principal, AclOperation::Read, &AclResource::group(gid))
                            .await
                            .is_allowed()
                        {
                            return Ok(deny_entire_request(
                                &req,
                                error_codes::GROUP_AUTHORIZATION_FAILED,
                            ));
                        }
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.topics),
                            |t| {
                                Some((
                                    AclOperation::Read,
                                    AclResource::kafka_topic(t.name.0.as_str()),
                                    error_codes::TOPIC_AUTHORIZATION_FAILED,
                                ))
                            },
                            |t, c| denied_offset_commit_topic(&t, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.topics = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::OffsetCommit(
                                    OffsetCommitResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_topics(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.topics = part.take_allowed();
                        req.raw_original = bytes::Bytes::new();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::OffsetCommit(ref mut cr) = resp.body {
                            cr.topics = part.merge(std::mem::take(&mut cr.topics));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::OffsetFetch(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.groups),
                            |g| {
                                Some((
                                    AclOperation::Describe,
                                    AclResource::group(g.group_id.0.as_str()),
                                    error_codes::GROUP_AUTHORIZATION_FAILED,
                                ))
                            },
                            |g, c| denied_offset_fetch_group(g.group_id, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.groups = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::OffsetFetch(
                                    OffsetFetchResponse::default()
                                        .with_throttle_time_ms(0)
                                        .with_groups(part.merge(Vec::new())),
                                ),
                            ));
                        }
                        r.groups = part.take_allowed();
                        req.raw_original = bytes::Bytes::new();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::OffsetFetch(ref mut of) = resp.body {
                            of.groups = part.merge(std::mem::take(&mut of.groups));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    KafkaRequestBody::DescribeGroups(r) => {
                        let mut part = partition_by_acl(
                            authz.as_ref(),
                            &principal,
                            std::mem::take(&mut r.groups),
                            |gid| {
                                Some((
                                    AclOperation::Describe,
                                    AclResource::group(gid.0.as_str()),
                                    error_codes::GROUP_AUTHORIZATION_FAILED,
                                ))
                            },
                            |gid, c| denied_describe_group(gid, v, c),
                        )
                        .await;
                        if part.denied.is_empty() {
                            r.groups = part.take_allowed();
                            return inner.call(req).await;
                        }
                        if part.allowed.is_empty() {
                            let mut dr = DescribeGroupsResponse::default()
                                .with_groups(part.merge(Vec::new()));
                            if v >= 1 {
                                dr = dr.with_throttle_time_ms(0);
                            }
                            return Ok(KafkaResponse::from_body(
                                &req,
                                KafkaResponseBody::DescribeGroups(dr),
                            ));
                        }
                        r.groups = part.take_allowed();
                        req.raw_original = bytes::Bytes::new();
                        let mut resp = inner.call(req).await?;
                        if let KafkaResponseBody::DescribeGroups(ref mut dr) = resp.body {
                            dr.groups = part.merge(std::mem::take(&mut dr.groups));
                            resp.sample_error_code = resp.body.sample_error_code(resp.api_version);
                        }
                        Ok(resp)
                    }

                    _ => inner.call(req).await,
                }
            }),
        }
    }
}

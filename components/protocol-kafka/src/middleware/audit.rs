//! Zero-allocation hot-path structured audit logging layer for Kafka administrative mutations
//! and AuthN/AuthZ denials.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use broker_core::security::{AuditEvent, AuditOutcome, AuditSink, Principal, ProtocolKind};
use kafka_protocol::messages::ApiKey;
use kafka_protocol::protocol::StrBytes;
use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse, KafkaResponseBody};
use crate::error_codes;

/// Tower [`Layer`] emitting [`AuditEvent`]s for administrative mutations (`CreateTopics`,
/// `DeleteTopics`, `AlterConfigs`, `IncrementalAlterConfigs`) and authentication/authorization
/// denials (`29`, `30`, `31`, `58`).
///
/// Performs **zero** heap allocations on non-admin allowed hot-path requests (`Produce`, `Fetch`,
/// `ListOffsets`, `Heartbeat`, etc.) by using a concrete `pin-project-lite` future and computing
/// resource strings lazily only when an audit event is actually emitted.
#[derive(Clone)]
pub struct AuditLayer {
    sink: Arc<dyn AuditSink>,
}

impl AuditLayer {
    pub fn new(sink: Arc<dyn AuditSink>) -> Self {
        Self { sink }
    }
}

impl<S> Layer<S> for AuditLayer {
    type Service = AuditService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        AuditService {
            inner,
            sink: self.sink.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AuditService<S> {
    inner: S,
    sink: Arc<dyn AuditSink>,
}

#[inline]
fn is_admin_mutation(api_key: ApiKey) -> bool {
    matches!(
        api_key,
        ApiKey::CreateTopics
            | ApiKey::DeleteTopics
            | ApiKey::AlterConfigs
            | ApiKey::IncrementalAlterConfigs
    )
}

#[inline]
fn is_security_denial(code: i16) -> bool {
    matches!(
        code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
            | error_codes::GROUP_AUTHORIZATION_FAILED
            | error_codes::CLUSTER_AUTHORIZATION_FAILED
            | error_codes::SASL_AUTHENTICATION_FAILED
    )
}

/// Summarize target resources for admin mutation requests (only called on admin ops).
fn summarize_admin_request(body: &KafkaRequestBody) -> String {
    match body {
        KafkaRequestBody::CreateTopics(r) => {
            let names: Vec<&str> = r.topics.iter().map(|t| t.name.0.as_str()).collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaRequestBody::DeleteTopics(r) => {
            let names: Vec<&str> = if !r.topics.is_empty() {
                r.topics
                    .iter()
                    .filter_map(|t| t.name.as_ref().map(|n| n.0.as_str()))
                    .collect()
            } else {
                r.topic_names.iter().map(|n| n.0.as_str()).collect()
            };
            format!("topics:[{}]", names.join(","))
        }
        KafkaRequestBody::AlterConfigs(r) => {
            let names: Vec<&str> = r
                .resources
                .iter()
                .map(|x| x.resource_name.as_str())
                .collect();
            format!("configs:[{}]", names.join(","))
        }
        KafkaRequestBody::IncrementalAlterConfigs(r) => {
            let names: Vec<&str> = r
                .resources
                .iter()
                .map(|x| x.resource_name.as_str())
                .collect();
            format!("configs:[{}]", names.join(","))
        }
        _ => "cluster".to_string(),
    }
}

/// Lazily summarize denied resource(s) from the response body only when a security denial occurs.
fn summarize_denied_response(body: &KafkaResponseBody) -> String {
    match body {
        KafkaResponseBody::Produce(r) => {
            let names: Vec<&str> = r
                .responses
                .iter()
                .filter(|t| {
                    t.partition_responses
                        .iter()
                        .any(|p| is_security_denial(p.error_code))
                })
                .map(|t| t.name.0.as_str())
                .collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaResponseBody::Fetch(r) => {
            let names: Vec<String> = r
                .responses
                .iter()
                .filter(|t| {
                    t.partitions
                        .iter()
                        .any(|p| is_security_denial(p.error_code))
                })
                .map(|t| {
                    if !t.topic.0.is_empty() {
                        t.topic.0.to_string()
                    } else {
                        t.topic_id.to_string()
                    }
                })
                .collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaResponseBody::ListOffsets(r) => {
            let names: Vec<&str> = r
                .topics
                .iter()
                .filter(|t| {
                    t.partitions
                        .iter()
                        .any(|p| is_security_denial(p.error_code))
                })
                .map(|t| t.name.0.as_str())
                .collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaResponseBody::Metadata(r) => {
            let names: Vec<&str> = r
                .topics
                .iter()
                .filter(|t| is_security_denial(t.error_code))
                .filter_map(|t| t.name.as_ref().map(|n| n.0.as_str()))
                .collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaResponseBody::DescribeConfigs(r) => {
            let names: Vec<&str> = r
                .results
                .iter()
                .filter(|x| is_security_denial(x.error_code))
                .map(|x| x.resource_name.as_str())
                .collect();
            format!("configs:[{}]", names.join(","))
        }
        KafkaResponseBody::OffsetCommit(r) => {
            let names: Vec<&str> = r
                .topics
                .iter()
                .filter(|t| {
                    t.partitions
                        .iter()
                        .any(|p| is_security_denial(p.error_code))
                })
                .map(|t| t.name.0.as_str())
                .collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaResponseBody::OffsetFetch(r) if !r.groups.is_empty() => {
            let names: Vec<&str> = r
                .groups
                .iter()
                .filter(|g| is_security_denial(g.error_code))
                .map(|g| g.group_id.0.as_str())
                .collect();
            format!("groups:[{}]", names.join(","))
        }
        KafkaResponseBody::DescribeGroups(r) => {
            let names: Vec<&str> = r
                .groups
                .iter()
                .filter(|g| is_security_denial(g.error_code))
                .map(|g| g.group_id.0.as_str())
                .collect();
            format!("groups:[{}]", names.join(","))
        }
        KafkaResponseBody::JoinGroup(_)
        | KafkaResponseBody::SyncGroup(_)
        | KafkaResponseBody::Heartbeat(_)
        | KafkaResponseBody::LeaveGroup(_)
        | KafkaResponseBody::OffsetFetch(_) => "group".to_string(),
        _ => "cluster".to_string(),
    }
}

pin_project! {
    pub struct AuditFuture<F> {
        #[pin]
        inner: F,
        sink: Arc<dyn AuditSink>,
        action: &'static str,
        admin_resource: Option<String>,
        client_host: Arc<str>,
        client_id: Option<StrBytes>,
        principal: Principal,
    }
}

impl<F> Future for AuditFuture<F>
where
    F: Future<Output = Result<KafkaResponse, crate::errors::KafkaError>>,
{
    type Output = Result<KafkaResponse, crate::errors::KafkaError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(res) => {
                if this.sink.is_enabled() {
                    match &res {
                        Ok(resp) => {
                            let code = resp.sample_error_code;
                            let denied = is_security_denial(code);
                            if this.admin_resource.is_some() || denied {
                                let outcome = if denied {
                                    AuditOutcome::Denied
                                } else if code == error_codes::NONE {
                                    AuditOutcome::Allowed
                                } else {
                                    AuditOutcome::Error
                                };
                                let resource = this
                                    .admin_resource
                                    .take()
                                    .unwrap_or_else(|| summarize_denied_response(&resp.body));
                                let event = AuditEvent {
                                    timestamp_ms: AuditEvent::now_ms(),
                                    protocol: ProtocolKind::Kafka,
                                    principal: this.principal.clone(),
                                    client_host: this.client_host.to_string(),
                                    client_id: this.client_id.as_deref().unwrap_or("").to_string(),
                                    action: (*this.action).to_string(),
                                    resource,
                                    outcome,
                                    error_code: code,
                                };
                                this.sink.record(event);
                            }
                        }
                        Err(_) => {
                            if let Some(resource) = this.admin_resource.take() {
                                let event = AuditEvent {
                                    timestamp_ms: AuditEvent::now_ms(),
                                    protocol: ProtocolKind::Kafka,
                                    principal: this.principal.clone(),
                                    client_host: this.client_host.to_string(),
                                    client_id: this.client_id.as_deref().unwrap_or("").to_string(),
                                    action: (*this.action).to_string(),
                                    resource,
                                    outcome: AuditOutcome::Error,
                                    error_code: error_codes::UNKNOWN_SERVER_ERROR,
                                };
                                this.sink.record(event);
                            }
                        }
                    }
                }
                Poll::Ready(res)
            }
        }
    }
}

impl<S> Service<KafkaRequest> for AuditService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = crate::errors::KafkaError>,
{
    type Response = KafkaResponse;
    type Error = crate::errors::KafkaError;
    type Future = AuditFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        let action = req.api_label();
        let admin_resource = if self.sink.is_enabled() && is_admin_mutation(req.api_key) {
            Some(summarize_admin_request(&req.body))
        } else {
            None
        };
        let client_host = req.client_host.clone();
        let client_id = req.client_id.clone();
        let principal = req.principal.clone();
        AuditFuture {
            inner: self.inner.call(req),
            sink: self.sink.clone(),
            action,
            admin_resource,
            client_host,
            client_id,
            principal,
        }
    }
}

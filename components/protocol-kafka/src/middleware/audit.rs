//! Structured audit logging layer for Kafka administrative mutations and AuthN/AuthZ denials.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use broker_core::security::{AuditEvent, AuditOutcome, AuditSink, ProtocolKind};
use kafka_protocol::messages::ApiKey;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse};
use crate::error_codes;

/// Tower [`Layer`] emitting [`AuditEvent`]s for administrative mutations (`CreateTopics`,
/// `DeleteTopics`, `AlterConfigs`, `IncrementalAlterConfigs`) and authentication/authorization
/// denials (`29`, `30`, `31`, `58`).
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

fn is_admin_mutation(api_key: ApiKey) -> bool {
    matches!(
        api_key,
        ApiKey::CreateTopics
            | ApiKey::DeleteTopics
            | ApiKey::AlterConfigs
            | ApiKey::IncrementalAlterConfigs
    )
}

fn is_security_denial(code: i16) -> bool {
    matches!(
        code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
            | error_codes::GROUP_AUTHORIZATION_FAILED
            | error_codes::CLUSTER_AUTHORIZATION_FAILED
            | error_codes::SASL_AUTHENTICATION_FAILED
    )
}

fn summarize_resource(body: &KafkaRequestBody) -> String {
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
        KafkaRequestBody::DescribeConfigs(r) => {
            let names: Vec<&str> = r
                .resources
                .iter()
                .map(|x| x.resource_name.as_str())
                .collect();
            format!("configs:[{}]", names.join(","))
        }
        KafkaRequestBody::Produce(r) => {
            let names: Vec<&str> = r.topic_data.iter().map(|t| t.name.0.as_str()).collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaRequestBody::Fetch(r) => {
            let names: Vec<String> = r
                .topics
                .iter()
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
        KafkaRequestBody::ListOffsets(r) => {
            let names: Vec<&str> = r.topics.iter().map(|t| t.name.0.as_str()).collect();
            format!("topics:[{}]", names.join(","))
        }
        KafkaRequestBody::Metadata(r) => match &r.topics {
            Some(ts) => {
                let names: Vec<&str> = ts
                    .iter()
                    .filter_map(|t| t.name.as_ref().map(|n| n.0.as_str()))
                    .collect();
                format!("topics:[{}]", names.join(","))
            }
            None => "topics:*".to_string(),
        },
        KafkaRequestBody::JoinGroup(r) => format!("group:{}", r.group_id.0),
        KafkaRequestBody::SyncGroup(r) => format!("group:{}", r.group_id.0),
        KafkaRequestBody::Heartbeat(r) => format!("group:{}", r.group_id.0),
        KafkaRequestBody::LeaveGroup(r) => format!("group:{}", r.group_id.0),
        KafkaRequestBody::OffsetCommit(r) => format!("group:{}", r.group_id.0),
        KafkaRequestBody::OffsetFetch(r) => {
            if !r.groups.is_empty() {
                let gids: Vec<&str> = r.groups.iter().map(|g| g.group_id.0.as_str()).collect();
                format!("groups:[{}]", gids.join(","))
            } else {
                format!("group:{}", r.group_id.0)
            }
        }
        KafkaRequestBody::DescribeGroups(r) => {
            let gids: Vec<&str> = r.groups.iter().map(|g| g.0.as_str()).collect();
            format!("groups:[{}]", gids.join(","))
        }
        KafkaRequestBody::FindCoordinator(r) => {
            if !r.coordinator_keys.is_empty() {
                let keys: Vec<&str> = r.coordinator_keys.iter().map(|k| k.as_str()).collect();
                format!("coordinators:[{}]", keys.join(","))
            } else {
                format!("coordinator:{}", r.key)
            }
        }
        KafkaRequestBody::InitProducerId(_)
        | KafkaRequestBody::ListGroups(_)
        | KafkaRequestBody::ApiVersions => "cluster".to_string(),
    }
}

impl<S> Service<KafkaRequest> for AuditService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = anyhow::Error>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = KafkaResponse;
    type Error = anyhow::Error;
    type Future = Pin<Box<dyn Future<Output = Result<KafkaResponse, anyhow::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        let sink = self.sink.clone();
        let api_key = req.api_key;
        let action = req.api_label();
        let admin_op = is_admin_mutation(api_key);
        let client_host = req.client_host.clone();
        let client_id = req.client_id.clone();
        let principal = req.principal.clone();
        // Only allocate resource summary eagerly for admin ops or on security denial;
        // computing the short string here keeps `req` unborrowed for `inner.call(req)`.
        let resource = summarize_resource(&req.body);
        let fut = self.inner.call(req);
        Box::pin(async move {
            let res = fut.await;
            match &res {
                Ok(resp) => {
                    let code = resp.sample_error_code;
                    let denied = is_security_denial(code);
                    if admin_op || denied {
                        let outcome = if denied {
                            AuditOutcome::Denied
                        } else if code == error_codes::NONE {
                            AuditOutcome::Allowed
                        } else {
                            AuditOutcome::Error
                        };
                        sink.record(AuditEvent::now(
                            ProtocolKind::Kafka,
                            principal,
                            client_host,
                            client_id,
                            action,
                            resource,
                            outcome,
                            code,
                        ));
                    }
                }
                Err(_) if admin_op => {
                    sink.record(AuditEvent::now(
                        ProtocolKind::Kafka,
                        principal,
                        client_host,
                        client_id,
                        action,
                        resource,
                        AuditOutcome::Error,
                        error_codes::UNKNOWN_SERVER_ERROR,
                    ));
                }
                Err(_) => {}
            }
            res
        })
    }
}

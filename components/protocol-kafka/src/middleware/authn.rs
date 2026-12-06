//! Authentication (`AuthnLayer`) tower layer for Kafka requests.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use broker_core::security::{
    AuditEvent, AuditOutcome, AuditSink, AuthCredentials, Authenticator, ProtocolKind,
};
use kafka_protocol::messages::ApiKey;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};
use crate::error_codes;

use super::auth_deny::deny_entire_request;

/// Tower [`Layer`] authenticating Kafka requests via an independent [`Authenticator`] service.
///
/// Always permits `ApiVersions` for client bootstrap. Populates `req.principal` on success
/// and returns a typed `SASL_AUTHENTICATION_FAILED (58)` response + audit record on denial.
#[derive(Clone)]
pub struct AuthnLayer {
    authenticator: Arc<dyn Authenticator>,
    audit: Arc<dyn AuditSink>,
}

impl AuthnLayer {
    pub fn new(authenticator: Arc<dyn Authenticator>, audit: Arc<dyn AuditSink>) -> Self {
        Self {
            authenticator,
            audit,
        }
    }
}

impl<S> Layer<S> for AuthnLayer {
    type Service = AuthnService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        AuthnService {
            inner,
            authenticator: self.authenticator.clone(),
            audit: self.audit.clone(),
        }
    }
}

#[derive(Clone)]
pub struct AuthnService<S> {
    inner: S,
    authenticator: Arc<dyn Authenticator>,
    audit: Arc<dyn AuditSink>,
}

impl<S> Service<KafkaRequest> for AuthnService<S>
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

    fn call(&mut self, mut req: KafkaRequest) -> Self::Future {
        let authenticator = self.authenticator.clone();
        let audit = self.audit.clone();
        let mut inner = self.inner.clone();
        Box::pin(async move {
            if req.api_key == ApiKey::ApiVersions {
                return inner.call(req).await;
            }
            if req.principal.is_anonymous() {
                match authenticator
                    .authenticate(
                        ProtocolKind::Kafka,
                        &AuthCredentials::Anonymous,
                        &req.client_host,
                    )
                    .await
                {
                    Ok(principal) => {
                        req.principal = principal;
                    }
                    Err(_) => {
                        audit.record(AuditEvent::now(
                            ProtocolKind::Kafka,
                            req.principal.clone(),
                            req.client_host.clone(),
                            req.client_id.clone(),
                            req.api_label(),
                            "cluster",
                            AuditOutcome::Denied,
                            error_codes::SASL_AUTHENTICATION_FAILED,
                        ));
                        return Ok(deny_entire_request(
                            &req,
                            error_codes::SASL_AUTHENTICATION_FAILED,
                        ));
                    }
                }
            }
            inner.call(req).await
        })
    }
}

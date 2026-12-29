//! Authentication (`AuthnLayer` / `AuthnService`) tower middleware for Kafka requests
//! with zero-allocation pass-through on fast-path anonymous and pre-authenticated requests.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use broker_core::security::{
    AuditEvent, AuditOutcome, AuditSink, AuthCredentials, Authenticator, ProtocolKind,
};
use kafka_protocol::messages::ApiKey;
use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};
use crate::error_codes;

use super::auth_deny::deny_entire_request;

/// Tower [`Layer`] authenticating Kafka requests via an independent [`Authenticator`] service.
///
/// Always permits `ApiVersions` for client bootstrap. Uses a zero-allocation pass-through
/// future when `req.principal` is already authenticated or `authenticator.allows_anonymous_fast()`
/// returns `true`.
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

pin_project! {
    #[project = AuthnFutureProj]
    pub enum AuthnFuture<F> {
        PassThrough { #[pin] fut: F },
        Async { #[pin] fut: Pin<Box<dyn Future<Output = Result<KafkaResponse, crate::errors::KafkaError>> + Send>> },
    }
}

impl<F> Future for AuthnFuture<F>
where
    F: Future<Output = Result<KafkaResponse, crate::errors::KafkaError>>,
{
    type Output = Result<KafkaResponse, crate::errors::KafkaError>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            AuthnFutureProj::PassThrough { fut } => fut.poll(cx),
            AuthnFutureProj::Async { fut } => fut.poll(cx),
        }
    }
}

impl<S> Service<KafkaRequest> for AuthnService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = crate::errors::KafkaError>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = KafkaResponse;
    type Error = crate::errors::KafkaError;
    type Future = AuthnFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, mut req: KafkaRequest) -> Self::Future {
        if req.api_key == ApiKey::ApiVersions
            || !req.principal.is_anonymous()
            || self.authenticator.allows_anonymous_fast()
        {
            return AuthnFuture::PassThrough {
                fut: self.inner.call(req),
            };
        }

        let authenticator = self.authenticator.clone();
        let audit = self.audit.clone();
        let mut inner = self.inner.clone();
        AuthnFuture::Async {
            fut: Box::pin(async move {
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
                        inner.call(req).await
                    }
                    Err(_) => {
                        if audit.is_enabled() {
                            let event = AuditEvent {
                                timestamp_ms: AuditEvent::now_ms(),
                                protocol: ProtocolKind::Kafka,
                                principal: req.principal.clone(),
                                client_host: req.client_host.to_string(),
                                client_id: req.client_id_str().to_string(),
                                action: req.api_label().to_string(),
                                resource: "cluster".into(),
                                outcome: AuditOutcome::Denied,
                                error_code: error_codes::SASL_AUTHENTICATION_FAILED,
                            };
                            audit.record(event);
                        }
                        Ok(deny_entire_request(
                            &req,
                            error_codes::SASL_AUTHENTICATION_FAILED,
                        ))
                    }
                }
            }),
        }
    }
}

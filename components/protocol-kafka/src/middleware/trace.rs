//! `fastrace` distributed tracing layer for Kafka requests.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use fastrace::Span;
use fastrace::collector::SpanContext;
use fastrace::future::FutureExt as FastraceFutureExt;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};

/// Tower [`Layer`] wrapping each Kafka request in a `fastrace` root span.
#[derive(Debug, Clone, Copy, Default)]
pub struct TraceLayer;

impl TraceLayer {
    pub fn new() -> Self {
        Self
    }
}

impl<S> Layer<S> for TraceLayer {
    type Service = TraceService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TraceService { inner }
    }
}

#[derive(Debug, Clone)]
pub struct TraceService<S> {
    inner: S,
}

impl<S> Service<KafkaRequest> for TraceService<S>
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
        let span = Span::root("kafka.dispatch", SpanContext::random())
            .with_property(|| ("kafka.api_key", req.api_label().to_string()))
            .with_property(|| ("kafka.api_version", req.api_version.to_string()))
            .with_property(|| ("kafka.client_id", req.client_id.clone()))
            .with_property(|| ("net.peer.addr", req.client_host.clone()))
            .with_property(|| ("span.kind", "server"));
        let fut = self.inner.call(req);
        Box::pin(fut.in_span(span))
    }
}

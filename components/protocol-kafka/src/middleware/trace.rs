//! Zero-allocation `fastrace` distributed tracing layer for Kafka requests.

use std::task::{Context, Poll};

use fastrace::Span;
use fastrace::collector::SpanContext;
use fastrace::future::{FutureExt as FastraceFutureExt, InSpan};
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};

/// Tower [`Layer`] wrapping each Kafka request in a `fastrace` root span without heap-boxing
/// the returned future (`InSpan<S::Future>`).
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
    S: Service<KafkaRequest, Response = KafkaResponse, Error = anyhow::Error>,
{
    type Response = KafkaResponse;
    type Error = anyhow::Error;
    type Future = InSpan<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        let label = req.api_label();
        let api_version = req.api_version;
        let client_id = req.client_id.clone();
        let client_host = req.client_host.clone();
        let span = Span::root("kafka.dispatch", SpanContext::random())
            .with_property(|| ("kafka.api_key", label))
            .with_property(|| ("kafka.api_version", api_version.to_string()))
            .with_property(|| {
                (
                    "kafka.client_id",
                    client_id.as_deref().unwrap_or("").to_string(),
                )
            })
            .with_property(|| ("net.peer.addr", client_host.to_string()))
            .with_property(|| ("span.kind", "server"));
        self.inner.call(req).in_span(span)
    }
}

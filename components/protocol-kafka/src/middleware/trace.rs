//! Kafka request tracing layer.
//!
//! Without the `tracing` Cargo feature this is a pass-through: the future is the inner
//! future and no `fastrace` types are referenced. With the feature, a root span is built
//! only when a reporter is installed and the request is sampled (1/1024).

use std::task::{Context, Poll};

#[cfg(feature = "tracing")]
use std::sync::atomic::{AtomicU64, Ordering};

use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};

#[cfg(feature = "tracing")]
use fastrace::Span;
#[cfg(feature = "tracing")]
use fastrace::collector::SpanContext;

/// Sample 1 in every 1024 Kafka requests, matching the extent-node RPC sampler.
#[cfg(feature = "tracing")]
const HOT_PATH_SAMPLE_MASK: u64 = 0x3ff;

#[cfg(feature = "tracing")]
static KAFKA_TRACE_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(feature = "tracing")]
fn kafka_trace_sampled() -> bool {
    let n = KAFKA_TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
    (n & HOT_PATH_SAMPLE_MASK) == 0
}

/// Tower [`Layer`] wrapping sampled Kafka requests in a `fastrace` root span.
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

#[cfg(not(feature = "tracing"))]
pin_project! {
    pub struct TraceFuture<F> {
        #[pin]
        inner: F,
    }
}

#[cfg(feature = "tracing")]
pin_project! {
    pub struct TraceFuture<F> {
        #[pin]
        inner: F,
        span: Option<Span>,
    }
}

#[cfg(not(feature = "tracing"))]
impl<F> std::future::Future for TraceFuture<F>
where
    F: std::future::Future,
{
    type Output = F::Output;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().inner.poll(cx)
    }
}

#[cfg(feature = "tracing")]
impl<F> std::future::Future for TraceFuture<F>
where
    F: std::future::Future,
{
    type Output = F::Output;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _guard = this.span.as_ref().map(|span| span.set_local_parent());
        let result = this.inner.poll(cx);
        if result.is_ready() {
            this.span.take();
        }
        result
    }
}

impl<S> Service<KafkaRequest> for TraceService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = crate::errors::KafkaError>,
{
    type Response = KafkaResponse;
    type Error = crate::errors::KafkaError;
    type Future = TraceFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        #[cfg(not(feature = "tracing"))]
        {
            TraceFuture {
                inner: self.inner.call(req),
            }
        }
        #[cfg(feature = "tracing")]
        {
            if common::stats::tracing_active() && kafka_trace_sampled() {
                let label = req.api_label();
                let api_version = req.api_version;
                let client_id = req.client_id.clone();
                let client_host = req.client_host.clone();
                let inner = self.inner.call(req);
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
                TraceFuture {
                    inner,
                    span: Some(span),
                }
            } else {
                TraceFuture {
                    inner: self.inner.call(req),
                    span: None,
                }
            }
        }
    }
}

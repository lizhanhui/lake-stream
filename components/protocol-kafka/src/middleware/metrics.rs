//! Zero-allocation centralized Kafka request latency and error-code metrics layer.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::Duration;

use broker_core::metrics::BrokerMetrics;
use fastant::Instant;
use pin_project_lite::pin_project;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};
use crate::error_codes;

/// Tower [`Layer`] recording per-API request count, latency, and representative error code
/// with a concrete stack-allocated `pin-project-lite` future (zero heap allocations).
#[derive(Clone)]
pub struct MetricsLayer {
    metrics: Arc<BrokerMetrics>,
}

impl MetricsLayer {
    pub fn new(metrics: Arc<BrokerMetrics>) -> Self {
        Self { metrics }
    }
}

impl<S> Layer<S> for MetricsLayer {
    type Service = MetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        MetricsService {
            inner,
            metrics: self.metrics.clone(),
        }
    }
}

#[derive(Clone)]
pub struct MetricsService<S> {
    inner: S,
    metrics: Arc<BrokerMetrics>,
}

pin_project! {
    pub struct MetricsFuture<F> {
        #[pin]
        inner: F,
        metrics: Arc<BrokerMetrics>,
        label: &'static str,
        started: Option<Instant>,
    }
}

impl<F> Future for MetricsFuture<F>
where
    F: Future<Output = Result<KafkaResponse, anyhow::Error>>,
{
    type Output = Result<KafkaResponse, anyhow::Error>;

    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(res) => {
                let error_code = match &res {
                    Ok(resp) => resp.sample_error_code,
                    Err(_) => error_codes::UNKNOWN_SERVER_ERROR,
                };
                let duration = match *this.started {
                    Some(started) => started.elapsed(),
                    None => Duration::ZERO,
                };
                this.metrics
                    .record_kafka_request(this.label, error_code, duration);
                Poll::Ready(res)
            }
        }
    }
}

impl<S> Service<KafkaRequest> for MetricsService<S>
where
    S: Service<KafkaRequest, Response = KafkaResponse, Error = anyhow::Error>,
{
    type Response = KafkaResponse;
    type Error = anyhow::Error;
    type Future = MetricsFuture<S::Future>;

    #[inline]
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    #[inline]
    fn call(&mut self, req: KafkaRequest) -> Self::Future {
        let label = req.api_label();
        if self.metrics.tickers_enabled() {
            self.metrics
                .kafka_requests_total
                .fetch_add(1, Ordering::Relaxed);
        }
        let started = self.metrics.histograms_enabled().then(Instant::now);
        MetricsFuture {
            inner: self.inner.call(req),
            metrics: self.metrics.clone(),
            label,
            started,
        }
    }
}

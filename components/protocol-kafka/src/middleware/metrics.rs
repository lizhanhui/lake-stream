//! Centralized Kafka request latency and error-code metrics layer.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Poll};
use std::time::Instant;

use broker_core::metrics::BrokerMetrics;
use tower_layer::Layer;
use tower_service::Service;

use crate::envelope::{KafkaRequest, KafkaResponse};
use crate::error_codes;

/// Tower [`Layer`] recording per-API request count, latency, and representative error code.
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

impl<S> Service<KafkaRequest> for MetricsService<S>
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
        let metrics = self.metrics.clone();
        let label = req.api_label();
        let started = Instant::now();
        metrics.kafka_requests_total.fetch_add(1, Ordering::Relaxed);
        let fut = self.inner.call(req);
        Box::pin(async move {
            let res = fut.await;
            let error_code = match &res {
                Ok(resp) => resp.sample_error_code,
                Err(_) => error_codes::UNKNOWN_SERVER_ERROR,
            };
            metrics.record_kafka_request(label, error_code, started.elapsed());
            res
        })
    }
}

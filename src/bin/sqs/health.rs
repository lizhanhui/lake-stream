use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use broker_core::metrics::append_partition_prometheus;
use broker_core::partition::PartitionRuntime;
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::header::{CACHE_CONTROL, CONTENT_TYPE};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use protocol_sqs::SqsContext;
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;

/// Liveness is available during initial storage recovery, before admission opens.
#[derive(Default)]
pub(super) struct Health {
    ready: AtomicBool,
    pub(super) storage: OnceLock<Arc<PartitionRuntime>>,
    pub(super) sqs: OnceLock<Arc<SqsContext>>,
}

impl Health {
    pub(super) fn set_ready(&self, ready: bool) {
        if let Some(ctx) = self.sqs.get() {
            ctx.set_ready(ready);
        }
        self.ready.store(ready, Ordering::Release);
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire) && self.sqs.get().is_none_or(|ctx| ctx.ready())
    }

    fn metrics(&self) -> String {
        let ready = u8::from(self.is_ready());
        let mut text = format!("lake_partition_runtime_ready {ready}\n");
        if let Some(storage) = self.storage.get() {
            let server = storage.metrics_snapshot();
            append_partition_prometheus(&mut text, storage.kv.router_metrics(), server.as_ref());
        }
        if let Some(ctx) = self.sqs.get() {
            text.push_str(&ctx.metrics());
        }
        text
    }

    async fn respond(
        &self,
        request: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        let (status, body) = match (request.method(), request.uri().path()) {
            (&Method::GET, "/healthz") => (StatusCode::OK, "ok\n".into()),
            (&Method::GET, "/readyz") if self.is_ready() => (StatusCode::OK, "ready\n".into()),
            (&Method::GET, "/readyz") => (StatusCode::SERVICE_UNAVAILABLE, "not ready\n".into()),
            (&Method::GET, "/metrics") => (StatusCode::OK, self.metrics()),
            _ => (StatusCode::NOT_FOUND, String::new()),
        };
        let response = Response::builder()
            .status(status)
            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
            .header(CACHE_CONTROL, "no-store")
            .body(Full::new(Bytes::from(body)))
            .expect("static admin response headers");
        Ok(response)
    }

    pub(super) async fn serve(self: Arc<Self>, listener: TcpListener, stop: CancellationToken) {
        let mut requests = JoinSet::new();
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                Some(_) = requests.join_next() => {},
                incoming = listener.accept(), if requests.len() < 32 => {
                    let Ok((stream, _)) = incoming else {
                        sleep(Duration::from_millis(100)).await;
                        continue;
                    };
                    let health = self.clone();
                    requests.spawn(async move {
                        let service = service_fn(move |req| {
                            let health = health.clone();
                            async move { health.respond(req).await }
                        });
                        let connection = http1::Builder::new().keep_alive(false).max_buf_size(8192)
                            .serve_connection(TokioIo::new(stream), service);
                        let _ = timeout(Duration::from_secs(3), connection).await;
                    });
                }
            }
        }
        requests.shutdown().await;
    }
}

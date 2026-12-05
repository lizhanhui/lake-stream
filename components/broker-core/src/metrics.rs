use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use log::{info, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::metadata::BrokerMetadataStore;

/// Lock-free operational metrics for `lake-broker`.
#[derive(Default)]
pub struct BrokerMetrics {
    pub active_connections: AtomicU64,
    pub kafka_requests_total: AtomicU64,
    pub kafka_request_errors_total: AtomicU64,
    pub produce_requests_total: AtomicU64,
    pub produce_batches_total: AtomicU64,
    pub produce_bytes_total: AtomicU64,
    pub fetch_requests_total: AtomicU64,
    pub fetch_bytes_total: AtomicU64,
    pub fetch_long_poll_wakeups_total: AtomicU64,
    pub extent_cache_hits_total: AtomicU64,
    pub extent_cache_misses_total: AtomicU64,
}

impl BrokerMetrics {
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let _ = writeln!(out, "# TYPE lake_broker_active_connections gauge");
        let _ = writeln!(
            out,
            "lake_broker_active_connections {}",
            self.active_connections.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_kafka_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kafka_requests_total {}",
            self.kafka_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_kafka_request_errors_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kafka_request_errors_total {}",
            self.kafka_request_errors_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_produce_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_produce_requests_total {}",
            self.produce_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_produce_batches_total counter");
        let _ = writeln!(
            out,
            "lake_broker_produce_batches_total {}",
            self.produce_batches_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_produce_bytes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_produce_bytes_total {}",
            self.produce_bytes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_fetch_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_fetch_requests_total {}",
            self.fetch_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_fetch_bytes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_fetch_bytes_total {}",
            self.fetch_bytes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_fetch_long_poll_wakeups_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_fetch_long_poll_wakeups_total {}",
            self.fetch_long_poll_wakeups_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_extent_cache_hits_total counter");
        let _ = writeln!(
            out,
            "lake_broker_extent_cache_hits_total {}",
            self.extent_cache_hits_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_extent_cache_misses_total counter");
        let _ = writeln!(
            out,
            "lake_broker_extent_cache_misses_total {}",
            self.extent_cache_misses_total.load(Ordering::Relaxed)
        );
        out
    }
}

/// Lightweight HTTP server exposing `GET /healthz`, `GET /readyz`, and `GET /metrics`.
pub async fn spawn_health_server(
    bind_addr: &str,
    store: BrokerMetadataStore,
    metrics: Arc<BrokerMetrics>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    info!("lake-broker health/metrics HTTP server listening on {local_addr}");

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else {
                        continue;
                    };
                    let store = store.clone();
                    let metrics = metrics.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let Ok(n) = socket.read(&mut buf).await else { return };
                        if n == 0 { return; }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req
                            .lines()
                            .next()
                            .and_then(|l| l.split_whitespace().nth(1))
                            .unwrap_or("/");

                        let (status, content_type, body) = match path {
                            "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                            "/readyz" => match store.ping().await {
                                Ok(()) => ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string()),
                                Err(e) => {
                                    warn!("broker /readyz database ping failed: {e}");
                                    ("503 Service Unavailable", "text/plain; charset=utf-8", "not ready\n".to_string())
                                }
                            },
                            "/metrics" => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                metrics.render_prometheus(),
                            ),
                            _ => ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_string()),
                        };

                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    });
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    Ok(handle)
}

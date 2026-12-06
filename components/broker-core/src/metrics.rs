use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use log::{info, warn};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::BrokerContext;

/// Upper bounds (microseconds) for Kafka request latency histogram buckets (`KB-005`).
const LATENCY_BUCKETS_US: [u64; 5] = [1_000, 5_000, 20_000, 100_000, 500_000];

#[derive(Default)]
struct LatencyHistogram {
    buckets: [u64; 6], // 5 finite buckets + +Inf
    sum_us: u64,
    count: u64,
}

impl LatencyHistogram {
    fn observe(&mut self, us: u64) {
        self.sum_us = self.sum_us.saturating_add(us);
        self.count += 1;
        for (idx, &bound) in LATENCY_BUCKETS_US.iter().enumerate() {
            if us <= bound {
                self.buckets[idx] += 1;
            }
        }
        self.buckets[5] += 1;
    }
}

/// Lock-free + labeled operational metrics for `lake-broker` (`KB-005`).
#[derive(Default)]
pub struct BrokerMetrics {
    pub active_connections: AtomicU64,
    pub kafka_requests_total: AtomicU64,
    pub kafka_request_errors_total: AtomicU64,
    pub produce_requests_total: AtomicU64,
    pub produce_batches_total: AtomicU64,
    pub produce_bytes_total: AtomicU64,
    pub init_producer_id_total: AtomicU64,
    pub fetch_requests_total: AtomicU64,
    pub fetch_bytes_total: AtomicU64,
    pub fetch_long_poll_wakeups_total: AtomicU64,
    pub extent_cache_hits_total: AtomicU64,
    pub extent_cache_misses_total: AtomicU64,
    pub mqtt_active_connections: AtomicU64,
    pub mqtt_publishes_in_total: AtomicU64,
    pub mqtt_publishes_out_total: AtomicU64,
    pub mqtt_subscribes_total: AtomicU64,
    pub mqtt_session_takeovers_total: AtomicU64,
    pub mqtt_wills_fired_total: AtomicU64,
    by_api_error: Mutex<HashMap<(&'static str, i16), u64>>,
    latency_by_api: Mutex<HashMap<&'static str, LatencyHistogram>>,
}

impl BrokerMetrics {
    /// Record per-API request latency and resulting Kafka protocol error code (`0` = OK).
    pub fn record_kafka_request(
        &self,
        api_name: &'static str,
        error_code: i16,
        duration: Duration,
    ) {
        let us = duration.as_micros().min(u64::MAX as u128) as u64;
        if error_code != 0 {
            self.kafka_request_errors_total
                .fetch_add(1, Ordering::Relaxed);
        }
        {
            let mut map = self.by_api_error.lock();
            *map.entry((api_name, error_code)).or_insert(0) += 1;
        }
        {
            let mut hmap = self.latency_by_api.lock();
            hmap.entry(api_name).or_default().observe(us);
        }
    }

    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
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
        let _ = writeln!(out, "# TYPE lake_broker_init_producer_id_total counter");
        let _ = writeln!(
            out,
            "lake_broker_init_producer_id_total {}",
            self.init_producer_id_total.load(Ordering::Relaxed)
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
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_active_connections gauge");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_active_connections {}",
            self.mqtt_active_connections.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_publishes_in_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_publishes_in_total {}",
            self.mqtt_publishes_in_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_publishes_out_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_publishes_out_total {}",
            self.mqtt_publishes_out_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_subscribes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_subscribes_total {}",
            self.mqtt_subscribes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_mqtt_session_takeovers_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_session_takeovers_total {}",
            self.mqtt_session_takeovers_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_wills_fired_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_wills_fired_total {}",
            self.mqtt_wills_fired_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(out, "# TYPE lake_broker_kafka_api_responses_total counter");
        {
            let map = self.by_api_error.lock();
            for ((api, code), count) in map.iter() {
                let _ = writeln!(
                    out,
                    "lake_broker_kafka_api_responses_total{{api=\"{api}\",error_code=\"{code}\"}} {count}"
                );
            }
        }

        let _ = writeln!(
            out,
            "# TYPE lake_broker_kafka_request_duration_us histogram"
        );
        {
            let hmap = self.latency_by_api.lock();
            for (api, h) in hmap.iter() {
                for (idx, &bound) in LATENCY_BUCKETS_US.iter().enumerate() {
                    let _ = writeln!(
                        out,
                        "lake_broker_kafka_request_duration_us_bucket{{api=\"{api}\",le=\"{bound}\"}} {}",
                        h.buckets[idx]
                    );
                }
                let _ = writeln!(
                    out,
                    "lake_broker_kafka_request_duration_us_bucket{{api=\"{api}\",le=\"+Inf\"}} {}",
                    h.buckets[5]
                );
                let _ = writeln!(
                    out,
                    "lake_broker_kafka_request_duration_us_sum{{api=\"{api}\"}} {}",
                    h.sum_us
                );
                let _ = writeln!(
                    out,
                    "lake_broker_kafka_request_duration_us_count{{api=\"{api}\"}} {}",
                    h.count
                );
            }
        }

        out
    }
}

/// Evaluate full broker readiness (`KB-005`):
/// 1. MySQL metadata database reachable (`SELECT 1`)
/// 2. This process's `(broker_id, incarnation_id)` is still registered alive in `broker_node`
/// 3. LakeStream `StreamManager` reachable
pub async fn check_readiness(ctx: &BrokerContext) -> Result<(), String> {
    if let Err(e) = ctx.store.ping().await {
        return Err(format!("mysql ping failed: {e}"));
    }
    if !ctx.registry.is_registered_alive() {
        return Err(format!(
            "broker {} incarnation {} is fenced or expired",
            ctx.registry.local().broker_id,
            ctx.registry.local().incarnation_id
        ));
    }
    match tokio::time::timeout(
        Duration::from_secs(2),
        ctx.log_manager.cluster_client().ping_sm(),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(format!("stream-manager unreachable: {e}")),
        Err(_) => Err("stream-manager ping timed out".to_string()),
    }
}

/// Lightweight HTTP server exposing `GET /healthz`, `GET /readyz`, and `GET /metrics`.
pub async fn spawn_health_server(
    bind_addr: &str,
    ctx: Arc<BrokerContext>,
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
                    let req_ctx = ctx.clone();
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
                            "/readyz" => match check_readiness(&req_ctx).await {
                                Ok(()) => ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string()),
                                Err(reason) => {
                                    warn!("broker /readyz failed: {reason}");
                                    ("503 Service Unavailable", "text/plain; charset=utf-8", format!("not ready: {reason}\n"))
                                }
                            },
                            "/metrics" => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                req_ctx.metrics.render_prometheus(),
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

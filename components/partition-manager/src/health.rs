//! Lightweight PM HTTP `/healthz`, `/readyz`, and `/metrics` endpoint plus bounded-label metrics.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use partition_api::broker::PmAdmissionClass;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// Bounded-label operational metrics for Partition Manager control & broker metadata paths.
#[derive(Default)]
pub struct PmMetrics {
    pub req_lifecycle_ok: AtomicU64,
    pub req_lifecycle_rejected: AtomicU64,
    pub req_lifecycle_busy: AtomicU64,
    pub req_ordinary_ok: AtomicU64,
    pub req_ordinary_rejected: AtomicU64,
    pub req_ordinary_busy: AtomicU64,
    pub req_bulk_ok: AtomicU64,
    pub req_bulk_rejected: AtomicU64,
    pub req_bulk_busy: AtomicU64,
    pub req_unavailable: AtomicU64,
    pub clock_fault: AtomicBool,
    pub policy_mismatch: AtomicBool,
    pub fences_total: AtomicU64,
    pub stale_claims_total: AtomicU64,
    pub staged_bytes: AtomicU64,
    pub snapshot_install_failures_total: AtomicU64,
}

impl PmMetrics {
    pub fn record_outcome(&self, class: PmAdmissionClass, outcome: MetricOutcome) {
        let counter = match (class, outcome) {
            (PmAdmissionClass::Lifecycle, MetricOutcome::Ok) => &self.req_lifecycle_ok,
            (PmAdmissionClass::Lifecycle, MetricOutcome::Rejected) => &self.req_lifecycle_rejected,
            (PmAdmissionClass::Lifecycle, MetricOutcome::Busy) => &self.req_lifecycle_busy,
            (PmAdmissionClass::Ordinary, MetricOutcome::Ok) => &self.req_ordinary_ok,
            (PmAdmissionClass::Ordinary, MetricOutcome::Rejected) => &self.req_ordinary_rejected,
            (PmAdmissionClass::Ordinary, MetricOutcome::Busy) => &self.req_ordinary_busy,
            (PmAdmissionClass::Bulk, MetricOutcome::Ok) => &self.req_bulk_ok,
            (PmAdmissionClass::Bulk, MetricOutcome::Rejected) => &self.req_bulk_rejected,
            (PmAdmissionClass::Bulk, MetricOutcome::Busy) => &self.req_bulk_busy,
            (_, MetricOutcome::Unavailable) => &self.req_unavailable,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn is_healthy(&self) -> Result<(), &'static str> {
        if self.clock_fault.load(Ordering::Acquire) {
            return Err("untrusted clock or backwards jump exceeded max_clock_error_ms");
        }
        if self.policy_mismatch.load(Ordering::Acquire) {
            return Err("local [broker_metadata] config mismatches persisted cluster BrokerPolicy");
        }
        Ok(())
    }

    pub fn render_prometheus(&self, backend: &str) -> String {
        format!(
            concat!(
                "# TYPE pm_requests_total counter\n",
                "pm_requests_total{{backend=\"{b}\",class=\"lifecycle\",outcome=\"ok\"}} {lo}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"lifecycle\",outcome=\"rejected\"}} {lr}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"lifecycle\",outcome=\"busy\"}} {lb}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"ordinary\",outcome=\"ok\"}} {oo}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"ordinary\",outcome=\"rejected\"}} {or_}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"ordinary\",outcome=\"busy\"}} {ob}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"bulk\",outcome=\"ok\"}} {bo}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"bulk\",outcome=\"rejected\"}} {br}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"bulk\",outcome=\"busy\"}} {bb}\n",
                "pm_requests_total{{backend=\"{b}\",class=\"all\",outcome=\"unavailable\"}} {unavail}\n",
                "# TYPE pm_clock_fault gauge\n",
                "pm_clock_fault{{backend=\"{b}\"}} {cf}\n",
                "# TYPE pm_policy_mismatch gauge\n",
                "pm_policy_mismatch{{backend=\"{b}\"}} {pm}\n",
                "# TYPE pm_fences_total counter\n",
                "pm_fences_total{{backend=\"{b}\"}} {fences}\n",
                "# TYPE pm_stale_claims_total counter\n",
                "pm_stale_claims_total{{backend=\"{b}\"}} {stale}\n",
                "# TYPE pm_staged_bytes gauge\n",
                "pm_staged_bytes{{backend=\"{b}\"}} {staged}\n",
                "# TYPE pm_snapshot_install_failures_total counter\n",
                "pm_snapshot_install_failures_total{{backend=\"{b}\"}} {snap_fail}\n",
            ),
            b = backend,
            lo = self.req_lifecycle_ok.load(Ordering::Relaxed),
            lr = self.req_lifecycle_rejected.load(Ordering::Relaxed),
            lb = self.req_lifecycle_busy.load(Ordering::Relaxed),
            oo = self.req_ordinary_ok.load(Ordering::Relaxed),
            or_ = self.req_ordinary_rejected.load(Ordering::Relaxed),
            ob = self.req_ordinary_busy.load(Ordering::Relaxed),
            bo = self.req_bulk_ok.load(Ordering::Relaxed),
            br = self.req_bulk_rejected.load(Ordering::Relaxed),
            bb = self.req_bulk_busy.load(Ordering::Relaxed),
            unavail = self.req_unavailable.load(Ordering::Relaxed),
            cf = u8::from(self.clock_fault.load(Ordering::Relaxed)),
            pm = u8::from(self.policy_mismatch.load(Ordering::Relaxed)),
            fences = self.fences_total.load(Ordering::Relaxed),
            stale = self.stale_claims_total.load(Ordering::Relaxed),
            staged = self.staged_bytes.load(Ordering::Relaxed),
            snap_fail = self.snapshot_install_failures_total.load(Ordering::Relaxed),
        )
    }
}

#[derive(Clone, Copy)]
pub enum MetricOutcome {
    Ok,
    Rejected,
    Busy,
    Unavailable,
}

pub async fn spawn_health_server(
    bind_addr: &str,
    backend_label: &'static str,
    metrics: Arc<PmMetrics>,
    failover_metrics: Arc<crate::controller::FailoverMetrics>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(bind_addr).await?;
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    };
                    let metrics = Arc::clone(&metrics);
                    let failover_metrics = Arc::clone(&failover_metrics);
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
                            "/readyz" => match metrics.is_healthy() {
                                Ok(()) => ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string()),
                                Err(reason) => (
                                    "503 Service Unavailable",
                                    "text/plain; charset=utf-8",
                                    format!("not ready: {reason}\n"),
                                ),
                            },
                            "/metrics" => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                metrics.render_prometheus(backend_label),
                            ),
                            "/failover" => (
                                "200 OK",
                                "application/json",
                                serde_json::to_string(&failover_metrics.snapshot())
                                    .unwrap_or_else(|_| "{}".to_string()),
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

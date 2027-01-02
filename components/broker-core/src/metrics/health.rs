use std::sync::Arc;
use std::time::Duration;

use log::{info, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::BrokerContext;

pub trait ProtocolHealth: Send + Sync {
    fn ready(&self) -> bool;
    fn metrics(&self) -> String;
}

/// Evaluate full broker readiness (`KB-005`):
/// 1. Exact PM registration check for this process's `(broker_id, incarnation_id)`
/// 2. Unexpired local monotonic lease deadline (rechecked after awaits)
/// 3. LakeStream `StreamManager` reachable
pub async fn check_readiness(ctx: &BrokerContext) -> Result<(), String> {
    if !ctx.registry.is_registered_alive() {
        return Err(format!(
            "broker {} incarnation {} is fenced or expired",
            ctx.registry.local().broker_id,
            ctx.registry.local().incarnation_id
        ));
    }
    match ctx.registry.check_local_registration_live().await {
        Ok(true) => {}
        Ok(false) => {
            return Err(format!(
                "broker {} incarnation {} is fenced or expired in PM",
                ctx.registry.local().broker_id,
                ctx.registry.local().incarnation_id
            ));
        }
        Err(e) => return Err(format!("partition-manager unreachable: {e}")),
    }
    match tokio::time::timeout(
        Duration::from_secs(2),
        ctx.log_manager.cluster_client().ping_sm(),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(format!("stream-manager unreachable: {e}")),
        Err(_) => return Err("stream-manager ping timed out".to_string()),
    }
    if !ctx.is_route_admission_open() {
        return Err("MQTT route hydration still in progress".to_string());
    }
    if !ctx.registry.is_registered_alive() {
        return Err(format!(
            "broker {} incarnation {} expired during readiness check",
            ctx.registry.local().broker_id,
            ctx.registry.local().incarnation_id
        ));
    }
    Ok(())
}

/// Lightweight HTTP server exposing `GET /healthz`, `GET /readyz`, and `GET /metrics`.
pub async fn spawn_health_server(
    bind_addr: &str,
    ctx: Arc<BrokerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    info!("broker health/metrics HTTP server listening on {local_addr}");

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else {
                        tokio::time::sleep(Duration::from_millis(50)).await;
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
                            "/readyz/sqs" if req_ctx.config.sqs.is_some() => {
                                if req_ctx.sqs_health.get().is_some_and(|sqs| sqs.ready()) {
                                    ("200 OK", "text/plain; charset=utf-8", "ready\n".into())
                                } else {
                                    ("503 Service Unavailable", "text/plain; charset=utf-8", "not ready\n".into())
                                }
                            }
                            "/metrics" => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                req_ctx.render_prometheus(),
                            ),
                            "/debug/slow" => (
                                "200 OK",
                                "text/plain; charset=utf-8",
                                req_ctx.metrics.format_slow_events(),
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

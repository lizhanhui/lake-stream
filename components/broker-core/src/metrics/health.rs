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

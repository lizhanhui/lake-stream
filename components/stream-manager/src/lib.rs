pub mod allocator;
pub mod heartbeat_checker;
mod isolate;
pub mod metadata;
pub mod metrics;
pub mod store;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::heartbeat_checker::{MetadataGcConfig, run_heartbeat_checker};
use crate::metadata::MetadataStore;
use crate::metrics::{OtlpMetricsHandle, StreamManagerMetrics, init_otlp_metrics};
use crate::store::StreamManagerStore;
use common::config::StreamManagerConfig;
use log::{info, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// A running StreamManager with lifecycle management.
///
/// Created via [`StreamManager::start`], which connects to MySQL, binds the listener,
/// spawns all background tasks, and returns a handle. Call [`StreamManager::stop`]
/// for graceful shutdown.
pub struct StreamManager {
    /// The address this StreamManager is listening on.
    addr: SocketAddr,
    /// Optional HTTP health/metrics/drain-safety listener address (when `health_port > 0`).
    health_addr: Option<SocketAddr>,
    /// Shutdown signal sender — sending triggers graceful stop of all tasks.
    shutdown_tx: broadcast::Sender<()>,
    /// JoinHandles for all spawned background tasks.
    task_handles: Vec<JoinHandle<()>>,
    /// Optional OTLP/HTTP metrics provider flushed on graceful shutdown.
    otlp_metrics: Option<OtlpMetricsHandle>,
    /// Lock-free StreamManager metrics handle.
    metrics: Arc<metrics::StreamManagerMetrics>,
}

impl StreamManager {
    /// Start the StreamManager.
    ///
    /// 1. Connect to MySQL and run migrations.
    /// 2. Bind the TCP listener and determine the actual bound address.
    /// 3. Start the heartbeat checker background task (with leadership lease).
    /// 4. Spawn the accept loop.
    ///
    /// Returns a `StreamManager` handle for lifecycle management.
    pub async fn start(config: StreamManagerConfig) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        let mut task_handles = Vec::new();

        // 1. Connect to MySQL metadata store.
        let store = MetadataStore::connect_with_max_connections(
            &config.mysql_url(),
            config.mysql_max_connections,
        )
        .await
        .expect("failed to connect to MySQL");
        store.migrate().await.expect("failed to run migrations");
        info!(
            "StreamManager connected to MySQL: {}:{} (database={}, max_connections={})",
            config.mysql_host,
            config.mysql_port,
            config.mysql_database,
            config.mysql_max_connections
        );

        // 2. Bind TCP listener and get the actual bound address.
        let listener = TcpListener::bind(&config.listen_addr())
            .await
            .expect("failed to bind StreamManager listener");
        let local_addr = listener
            .local_addr()
            .expect("failed to get StreamManager local address");
        info!("StreamManager server bound on {local_addr}");

        // 3. Create StreamManagerStore (stateless — all state lives in MySQL)
        //    with configured ExtentNode RPC timeouts (#17).
        let stream_manager_store = Arc::new(StreamManagerStore::with_timeouts(
            store,
            Duration::from_millis(config.connect_timeout_ms),
            Duration::from_millis(config.request_timeout_ms),
        ));

        // 4. Spawn accept loop BEFORE startup reconciliation so the bound port
        //    actively serves requests without blocking behind unreachable ENs (#12).
        let server_sm_store = Arc::clone(&stream_manager_store);
        let active_conns = Arc::clone(&stream_manager_store.metrics().active_tcp_connections);
        let server_shutdown = shutdown_tx.subscribe();
        task_handles.push(tokio::spawn(async move {
            server::Server::builder("StreamManager")
                .listener(listener)
                .handler(server_sm_store)
                .active_connections(active_conns)
                .shutdown(server_shutdown)
                .build()
                .run()
                .await;
        }));

        // 5. Reconcile metadata with EN state concurrently with bounded parallelism
        //    (repair unready extents and catch up on missed UPDATE_EXTENT notifications).
        stream_manager_store.reconcile_on_startup().await;

        let effective_port = if config.port == 0 {
            local_addr.port()
        } else {
            config.port
        };
        let node_id = config.advertise_addr(effective_port);
        info!("StreamManager node-id={node_id}");

        // 6. Optional HTTP health, Prometheus `/metrics`, & cluster drain-safety server
        //    (`CARBON-009` + `CARBON-015`).
        let health_addr = if config.health_port > 0 {
            let health_bind = format!("{}:{}", config.bind_ip, config.health_port);
            match spawn_health_server(
                &health_bind,
                node_id.clone(),
                stream_manager_store.store().clone(),
                Arc::clone(stream_manager_store.metrics()),
                shutdown_tx.subscribe(),
            )
            .await
            {
                Ok((bound_addr, handle)) => {
                    task_handles.push(handle);
                    Some(bound_addr)
                }
                Err(e) => {
                    warn!("failed to bind StreamManager health server on {health_bind}: {e}");
                    None
                }
            }
        } else {
            None
        };

        // 7. Optional OTLP/HTTP metrics push (`CARBON-015`).
        let otlp_metrics = init_otlp_metrics(
            &config.otlp_metrics_endpoint,
            config.metrics_export_interval_secs,
            &node_id,
            Arc::clone(stream_manager_store.metrics()),
        );

        // 8. Start heartbeat checker with leadership lease (only the leader
        //    runs failover and metadata retention GC; all SMs compete for the lease).
        let heartbeat_sm_store = Arc::clone(&stream_manager_store);
        let heartbeat_check_interval =
            Duration::from_millis(config.heartbeat_check_interval_ms as u64);
        let lease_duration_secs = config.leadership_lease_duration_secs;
        let flush_staleness_threshold_ms = config.flush_staleness_threshold_ms;
        let gc_config = MetadataGcConfig {
            retention_secs: config.metadata_retention_secs,
            interval: Duration::from_secs(config.metadata_gc_interval_secs.max(1)),
            batch_size: config.metadata_gc_batch_size,
        };
        let heartbeat_shutdown = shutdown_tx.subscribe();
        task_handles.push(tokio::spawn(async move {
            run_heartbeat_checker(
                heartbeat_sm_store,
                node_id,
                heartbeat_check_interval,
                lease_duration_secs,
                flush_staleness_threshold_ms,
                gc_config,
                heartbeat_shutdown,
            )
            .await;
        }));

        let metrics = Arc::clone(stream_manager_store.metrics());
        StreamManager {
            addr: local_addr,
            health_addr,
            shutdown_tx,
            task_handles,
            otlp_metrics,
            metrics,
        }
    }

    /// The address this StreamManager is listening on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The HTTP health / metrics / drain-safety server address, if enabled (`health_port > 0`).
    pub fn health_addr(&self) -> Option<SocketAddr> {
        self.health_addr
    }

    /// Lock-free StreamManager metrics handle.
    pub fn metrics(&self) -> &Arc<metrics::StreamManagerMetrics> {
        &self.metrics
    }

    /// Gracefully stop the StreamManager: signal all tasks and await their completion.
    pub async fn stop(self) {
        info!("StreamManager stopping...");
        // Send shutdown signal to all tasks. Ignore error if no receivers remain.
        let _ = self.shutdown_tx.send(());
        // Await all task handles.
        for handle in self.task_handles {
            let _ = handle.await;
        }
        if let Some(otlp) = self.otlp_metrics {
            otlp.shutdown();
        }
        info!("StreamManager stopped");
    }
}

/// Spawn a lightweight HTTP/1.1 observability & drain-safety server serving
/// `GET /healthz`, `GET /readyz`, `GET /metrics` (Prometheus exposition format),
/// and `GET /cluster/drain-safe` (`CARBON-009` + `CARBON-015`).
pub async fn spawn_health_server(
    bind_addr: &str,
    node_id: String,
    store: MetadataStore,
    metrics: Arc<StreamManagerMetrics>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    info!(
        "StreamManager health/metrics server listening on http://{local_addr}/healthz (and /metrics)"
    );

    let handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => Some(res),
                _ = shutdown_rx.recv() => None,
            };
            let Some(Ok((mut stream, _))) = accept_res else {
                if accept_res.is_none() {
                    info!("StreamManager health/metrics server stopped");
                    break;
                }
                continue;
            };

            let store = store.clone();
            let metrics = Arc::clone(&metrics);
            let node_id = node_id.clone();
            tokio::spawn(async move {
                let mut req_buf = [0u8; 1024];
                let n =
                    match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut req_buf))
                        .await
                    {
                        Ok(Ok(n)) if n > 0 => n,
                        _ => return,
                    };
                let req_line = std::str::from_utf8(&req_buf[..n])
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or("");
                let target = req_line.split_whitespace().nth(1).unwrap_or("");
                let (path, query) = target.split_once('?').unwrap_or((target, ""));

                let (status, content_type, body) = match path {
                    "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                    "/readyz" => match store.ping().await {
                        Ok(()) => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                        Err(e) => {
                            metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                            (
                                "503 Service Unavailable",
                                "text/plain; charset=utf-8",
                                format!("mysql unavailable: {e}\n"),
                            )
                        }
                    },
                    "/metrics" => {
                        let inv = match store.get_inventory_metrics().await {
                            Ok(fresh) => {
                                metrics.update_inventory_cache(fresh);
                                fresh
                            }
                            Err(e) => {
                                warn!("SM /metrics inventory query failed: {e}");
                                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                                metrics.cached_inventory()
                            }
                        };
                        (
                            "200 OK",
                            "text/plain; version=0.0.4; charset=utf-8",
                            metrics.render_prometheus(&node_id, &inv),
                        )
                    }
                    "/cluster/drain-safe" => {
                        let exclude_node = query
                            .split('&')
                            .find_map(|kv| kv.strip_prefix("exclude_node="))
                            .filter(|v| !v.is_empty());
                        match store.get_cluster_drain_safety(exclude_node).await {
                            Ok(safety) if safety.is_safe() => (
                                "200 OK",
                                "text/plain; charset=utf-8",
                                "safe=true at_risk_sealed_s3_extents=0 under_replicated_active_s3_extents=0\n"
                                    .to_string(),
                            ),
                            Ok(safety) => (
                                "503 Service Unavailable",
                                "text/plain; charset=utf-8",
                                format!(
                                    "safe=false at_risk_sealed_s3_extents={} under_replicated_active_s3_extents={}\n",
                                    safety.at_risk_sealed_s3_extents,
                                    safety.under_replicated_active_s3_extents,
                                ),
                            ),
                            Err(e) => {
                                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                                (
                                    "503 Service Unavailable",
                                    "text/plain; charset=utf-8",
                                    format!("safe=false error={e}\n"),
                                )
                            }
                        }
                    }
                    _ => (
                        "404 Not Found",
                        "text/plain; charset=utf-8",
                        "not found\n".to_string(),
                    ),
                };

                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    Ok((local_addr, handle))
}

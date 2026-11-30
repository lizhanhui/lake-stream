pub mod allocator;
pub mod heartbeat_checker;
pub mod metadata;
pub mod store;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::metadata::MetadataStore;
use common::config::StreamManagerConfig;
use log::{info, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::heartbeat_checker::run_heartbeat_checker;
use crate::store::StreamManagerStore;

/// A running StreamManager with lifecycle management.
///
/// Created via [`StreamManager::start`], which connects to MySQL, binds the listener,
/// spawns all background tasks, and returns a handle. Call [`StreamManager::stop`]
/// for graceful shutdown.
pub struct StreamManager {
    /// The address this StreamManager is listening on.
    addr: SocketAddr,
    /// Optional HTTP health/drain-safety listener address (when `health_port > 0` or bound).
    health_addr: Option<SocketAddr>,
    /// Shutdown signal sender — sending triggers graceful stop of all tasks.
    shutdown_tx: broadcast::Sender<()>,
    /// JoinHandles for all spawned background tasks.
    task_handles: Vec<JoinHandle<()>>,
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
        let server_shutdown = shutdown_tx.subscribe();
        task_handles.push(tokio::spawn(async move {
            server::Server::builder("StreamManager")
                .listener(listener)
                .handler(server_sm_store)
                .shutdown(server_shutdown)
                .build()
                .run()
                .await;
        }));

        // 5. Reconcile metadata with EN state concurrently with bounded parallelism
        //    (repair unready extents and catch up on missed UPDATE_EXTENT notifications).
        stream_manager_store.reconcile_on_startup().await;

        // 6. Optional HTTP health & cluster drain-safety server (`CARBON-009`).
        let health_addr = if config.health_port > 0 {
            let health_bind = format!("{}:{}", config.bind_ip, config.health_port);
            match spawn_health_server(
                &health_bind,
                stream_manager_store.store().clone(),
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

        // 7. Start heartbeat checker with leadership lease (only the leader
        //    runs failover; all SMs compete for the lease).
        let heartbeat_sm_store = Arc::clone(&stream_manager_store);
        let effective_port = if config.port == 0 {
            local_addr.port()
        } else {
            config.port
        };
        let node_id = config.advertise_addr(effective_port);
        info!("StreamManager node-id={node_id}");
        let heartbeat_check_interval =
            Duration::from_millis(config.heartbeat_check_interval_ms as u64);
        let lease_duration_secs = config.leadership_lease_duration_secs;
        let flush_staleness_threshold_ms = config.flush_staleness_threshold_ms;
        let heartbeat_shutdown = shutdown_tx.subscribe();
        task_handles.push(tokio::spawn(async move {
            run_heartbeat_checker(
                heartbeat_sm_store,
                node_id,
                heartbeat_check_interval,
                lease_duration_secs,
                flush_staleness_threshold_ms,
                heartbeat_shutdown,
            )
            .await;
        }));

        StreamManager {
            addr: local_addr,
            health_addr,
            shutdown_tx,
            task_handles,
        }
    }

    /// The address this StreamManager is listening on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The HTTP health / drain-safety server address, if enabled (`health_port > 0`).
    pub fn health_addr(&self) -> Option<SocketAddr> {
        self.health_addr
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
        info!("StreamManager stopped");
    }
}

/// Spawn a lightweight HTTP/1.1 health & rolling-update drain-safety server
/// serving `GET /healthz`, `GET /readyz`, and `GET /cluster/drain-safe` (`CARBON-009`).
pub async fn spawn_health_server(
    bind_addr: &str,
    store: MetadataStore,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    info!("StreamManager health server listening on http://{local_addr}/healthz");

    let handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => Some(res),
                _ = shutdown_rx.recv() => None,
            };
            let Some(Ok((mut stream, _))) = accept_res else {
                if accept_res.is_none() {
                    info!("StreamManager health server stopped");
                    break;
                }
                continue;
            };

            let store = store.clone();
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

                let (status, body) = match path {
                    "/healthz" => ("200 OK", "ok\n".to_string()),
                    "/readyz" => match store.ping().await {
                        Ok(()) => ("200 OK", "ok\n".to_string()),
                        Err(e) => (
                            "503 Service Unavailable",
                            format!("mysql unavailable: {e}\n"),
                        ),
                    },
                    "/cluster/drain-safe" => {
                        let exclude_node = query
                            .split('&')
                            .find_map(|kv| kv.strip_prefix("exclude_node="))
                            .filter(|v| !v.is_empty());
                        match store.get_cluster_drain_safety(exclude_node).await {
                            Ok(safety) if safety.is_safe() => (
                                "200 OK",
                                "safe=true at_risk_sealed_s3_extents=0 under_replicated_active_s3_extents=0\n"
                                    .to_string(),
                            ),
                            Ok(safety) => (
                                "503 Service Unavailable",
                                format!(
                                    "safe=false at_risk_sealed_s3_extents={} under_replicated_active_s3_extents={}\n",
                                    safety.at_risk_sealed_s3_extents,
                                    safety.under_replicated_active_s3_extents,
                                ),
                            ),
                            Err(e) => (
                                "503 Service Unavailable",
                                format!("safe=false error={e}\n"),
                            ),
                        }
                    }
                    _ => ("404 Not Found", "not found\n".to_string()),
                };

                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    Ok((local_addr, handle))
}

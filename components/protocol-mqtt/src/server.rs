//! Stateless MQTT v3.1.1 & v5.0 TCP protocol server (`MqttServer`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::errors::BrokerError;
use log::{info, warn};
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinHandle;

use crate::retained::RetainedStore;
use crate::session::{ActiveSessions, MqttRuntime, serve_mqtt_connection};
use crate::store::MqttStateStore;
use crate::sub_trie::LocalSubTrie;
use crate::tailer::StreamTailerManager;
use crate::will::WillCoordinator;

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Stateless MQTT TCP protocol server sharing [`BrokerContext`] with `KafkaServer`.
pub struct MqttServer {
    addr: SocketAddr,
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    owns_context: bool,
    local_subs: Arc<LocalSubTrie>,
    will_coord: Arc<WillCoordinator>,
    shutdown_tx: watch::Sender<bool>,
    drain_notify: Arc<Notify>,
    accept_task: Option<JoinHandle<()>>,
    bg_tasks: Vec<JoinHandle<()>>,
}

impl MqttServer {
    /// Standalone convenience bootstrap: binds MQTT TCP listener and starts a dedicated
    /// [`BrokerContext`].
    pub async fn start(config: BrokerConfig) -> Result<Self, BrokerError> {
        let listener = TcpListener::bind(&config.mqtt_bind_addr()).await?;
        let bound_mqtt_port = listener.local_addr()?.port();
        let ctx = BrokerContext::start(
            config,
            BoundBrokerPorts {
                kafka_port: 0,
                mqtt_port: bound_mqtt_port,
                mesh_port: 0,
            },
        )
        .await?;
        let mut srv = Self::start_with_context(listener, ctx).await?;
        srv.owns_context = true;
        Ok(srv)
    }

    /// Start the MQTT TCP protocol server over a shared [`BrokerContext`] owned by the caller
    /// (used symmetrically alongside `KafkaServer::start_with_context`).
    pub async fn start_with_context(
        listener: TcpListener,
        ctx: Arc<BrokerContext>,
    ) -> Result<Self, BrokerError> {
        let addr = listener.local_addr()?;
        let max_connections = ctx.config.max_connections.max(1);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let drain_notify = Arc::new(Notify::new());
        let conn_semaphore = Arc::new(Semaphore::new(max_connections));

        let store = MqttStateStore::new(&ctx.store);
        let local_subs = LocalSubTrie::new(ctx.clone());
        let retained = RetainedStore::new(ctx.clone(), store.clone());
        retained.hydrate_index().await;
        let will_coord = WillCoordinator::new(ctx.clone(), store.clone(), retained.clone());
        let active_sessions = Arc::new(ActiveSessions::default());
        let tailer = StreamTailerManager::new(
            ctx.clone(),
            local_subs.clone(),
            retained.clone(),
            active_sessions.clone(),
        );

        let mut bg_tasks = Vec::new();
        bg_tasks.push(local_subs.spawn_background(shutdown_rx.clone()));
        bg_tasks.push(tailer.spawn_mesh_dispatcher(shutdown_rx.clone()));
        bg_tasks.extend(will_coord.spawn_background(shutdown_rx.clone()));

        let runtime = Arc::new(MqttRuntime {
            store: store.clone(),
            ctx: ctx.clone(),
            local_subs: local_subs.clone(),
            retained,
            will_coord: will_coord.clone(),
            active_sessions,
        });

        info!(
            "lake-broker MQTT TCP server listening on {addr} (broker_id={}, max_connections={max_connections})",
            ctx.registry.local().broker_id
        );

        let accept_notify = drain_notify.clone();
        let accept_rt = runtime.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer_addr)) => {
                                let Ok(permit) = conn_semaphore.clone().try_acquire_owned() else {
                                    warn!("mqtt connection limit ({max_connections}) reached; rejecting {peer_addr}");
                                    drop(stream);
                                    continue;
                                };
                                let conn_rt = accept_rt.clone();
                                let conn_sd = shutdown_rx.clone();
                                let conn_notify = accept_notify.clone();
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    let metrics = conn_rt.ctx.metrics.clone();
                                    serve_mqtt_connection(stream, peer_addr, conn_rt, conn_sd).await;
                                    if metrics.mqtt_active_connections.load(Ordering::Acquire) == 0 {
                                        conn_notify.notify_waiters();
                                    }
                                });
                            }
                            Err(e) => {
                                warn!("mqtt accept error: {e}");
                            }
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });

        Ok(Self {
            addr,
            ctx,
            store,
            owns_context: false,
            local_subs,
            will_coord,
            shutdown_tx,
            drain_notify,
            accept_task: Some(accept_task),
            bg_tasks,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn context(&self) -> &Arc<BrokerContext> {
        &self.ctx
    }

    pub fn state_store(&self) -> &MqttStateStore {
        &self.store
    }

    pub fn local_subs(&self) -> &Arc<LocalSubTrie> {
        &self.local_subs
    }

    pub fn will_coordinator(&self) -> &Arc<WillCoordinator> {
        &self.will_coord
    }

    /// Gracefully stop accepting MQTT connections, notify/drain active sessions, and stop
    /// background tasks.
    pub async fn stop(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(h) = self.accept_task.take() {
            let _ = h.await;
        }

        let deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
        while self
            .ctx
            .metrics
            .mqtt_active_connections
            .load(Ordering::Acquire)
            > 0
        {
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                warn!(
                    "lake-broker MQTT shutdown drain timed out with {} active connection(s)",
                    self.ctx
                        .metrics
                        .mqtt_active_connections
                        .load(Ordering::Relaxed)
                );
                break;
            }
            let _ = tokio::time::timeout(rem, self.drain_notify.notified()).await;
        }

        for h in self.bg_tasks.drain(..) {
            let _ = h.await;
        }
        if self.owns_context {
            self.ctx.stop().await;
        }
    }
}

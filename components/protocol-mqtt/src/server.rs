//! Stateless MQTT v3.1.1 & v5.0 protocol server (`MqttServer`) supporting TCP (`:1883`),
//! TLS / mTLS (`:8883`), WebSocket (`ws://`, default `:80`, disabled by default), and
//! WebSocket over TLS (`wss://`, default `:443`, auto-enabled when TLS certs are configured).

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::errors::BrokerError;
use broker_kv::TableId;
use log::{debug, info, warn};
use tokio::net::TcpListener;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;

use crate::index_store::IndexStore;
use crate::retained::RetainedStore;
use crate::session::{
    ActiveSessions, DEFAULT_CLOSE_CONCURRENCY, MqttRuntime, serve_mqtt_connection,
    serve_mqtt_stream,
};
use crate::session_store::SessionStore;
use crate::store::MqttStateStore;
use crate::sub_trie::LocalSubTrie;
use crate::sys_topics::spawn_sys_topic_publisher;
use crate::tailer::StreamTailerManager;
use crate::transport::{WsMqttStream, build_tls_acceptor, extract_tls_peer_cn};
use crate::will::{WillCoordinator, WillStore, is_redirect_only, verify_mqtt_table_coverage};

const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Optional additional pre-bound transport listeners passed into [`MqttServer::start_with_listeners`].
#[derive(Default)]
pub struct MqttExtraListeners {
    pub tls: Option<TcpListener>,
    pub ws: Option<TcpListener>,
    pub wss: Option<TcpListener>,
}

/// Stateless MQTT protocol server sharing [`BrokerContext`] with `KafkaServer`.
pub struct MqttServer {
    addr: SocketAddr,
    tls_addr: Option<SocketAddr>,
    ws_addr: Option<SocketAddr>,
    wss_addr: Option<SocketAddr>,
    ctx: Arc<BrokerContext>,
    store: MqttStateStore,
    retained: Arc<RetainedStore>,
    wills: Arc<WillStore>,
    owns_context: bool,
    local_subs: Arc<LocalSubTrie>,
    will_coord: Arc<WillCoordinator>,
    shutdown_tx: watch::Sender<bool>,
    drain_notify: Arc<Notify>,
    accept_tasks: Vec<JoinHandle<()>>,
    bg_tasks: Vec<JoinHandle<()>>,
}

impl MqttServer {
    /// Standalone convenience bootstrap: binds MQTT TCP listener (and any enabled TLS/WS/WSS
    /// listeners from `config`) and starts a dedicated [`BrokerContext`].
    pub async fn start(config: BrokerConfig) -> Result<Self, BrokerError> {
        let listener = TcpListener::bind(&config.mqtt_bind_addr()).await?;
        let bound_mqtt_port = listener.local_addr()?.port();
        let extra = bind_configured_extra_listeners(&config).await?;
        let ctx = BrokerContext::start(
            config,
            BoundBrokerPorts {
                kafka_port: 0,
                mqtt_port: bound_mqtt_port,
                mesh_port: 0,
            },
        )
        .await?;
        let mut srv = match Self::start_with_listeners(listener, extra, ctx.clone()).await {
            Ok(server) => server,
            Err(error) => {
                ctx.stop().await;
                return Err(error);
            }
        };
        srv.owns_context = true;
        Ok(srv)
    }

    /// Start the MQTT TCP protocol server over a shared [`BrokerContext`] owned by the caller
    /// (used symmetrically alongside `KafkaServer::start_with_context`).
    pub async fn start_with_context(
        listener: TcpListener,
        ctx: Arc<BrokerContext>,
    ) -> Result<Self, BrokerError> {
        Self::start_with_listeners(listener, MqttExtraListeners::default(), ctx).await
    }

    /// Start the MQTT protocol server with explicit TCP plus optional TLS / WS / WSS listeners.
    pub async fn start_with_listeners(
        listener: TcpListener,
        extra: MqttExtraListeners,
        ctx: Arc<BrokerContext>,
    ) -> Result<Self, BrokerError> {
        let addr = listener.local_addr()?;
        let tls_addr = extra.tls.as_ref().and_then(|l| l.local_addr().ok());
        let ws_addr = extra.ws.as_ref().and_then(|l| l.local_addr().ok());
        let wss_addr = extra.wss.as_ref().and_then(|l| l.local_addr().ok());

        let tls_acceptor: Option<TlsAcceptor> = if extra.tls.is_some() || extra.wss.is_some() {
            let cert = ctx.config.mqtt_tls_cert_path.as_deref().unwrap_or("");
            let key = ctx.config.mqtt_tls_key_path.as_deref().unwrap_or("");
            Some(build_tls_acceptor(
                cert,
                key,
                ctx.config.mqtt_tls_ca_path.as_deref(),
                ctx.config.mqtt_tls_require_client_cert,
            )?)
        } else {
            None
        };

        let max_connections = ctx.config.max_connections.max(1);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let drain_notify = Arc::new(Notify::new());
        let conn_semaphore = Arc::new(Semaphore::new(max_connections));

        verify_mqtt_table_coverage(&ctx).await?;
        let table = TableId(ctx.config.mqtt_retained_table_id);
        let (sessions, indexes, wills) = if is_redirect_only(&ctx.config) {
            (
                SessionStore::disabled(table),
                IndexStore::disabled(table),
                WillStore::disabled(table),
            )
        } else {
            (
                SessionStore::new(ctx.kv.clone(), table),
                IndexStore::new(ctx.kv.clone(), table),
                WillStore::new(ctx.kv.clone(), table),
            )
        };
        let store = MqttStateStore::new(sessions, indexes)
            .with_registry(ctx.registry.clone())
            .with_metrics(ctx.metrics.clone());
        let local_subs = LocalSubTrie::new(ctx.clone());
        let retained = RetainedStore::from_context(&ctx);
        let will_coord =
            WillCoordinator::new(ctx.clone(), store.clone(), retained.clone(), wills.clone());
        let active_sessions = Arc::new(ActiveSessions::default());
        let tailer =
            StreamTailerManager::new(ctx.clone(), local_subs.clone(), active_sessions.clone());

        let mut bg_tasks = Vec::new();
        bg_tasks.push(local_subs.spawn_background(shutdown_rx.clone()));
        bg_tasks.push(tailer.spawn_mesh_dispatcher(shutdown_rx.clone()));
        bg_tasks.extend(will_coord.spawn_background(shutdown_rx.clone()));
        if ctx.config.mqtt_sys_topic_interval_secs > 0 {
            bg_tasks.push(spawn_sys_topic_publisher(
                ctx.clone(),
                local_subs.clone(),
                retained.clone(),
                ctx.config.mqtt_sys_topic_interval_secs,
                shutdown_rx.clone(),
            ));
        }

        let runtime = Arc::new(MqttRuntime {
            store: store.clone(),
            ctx: ctx.clone(),
            local_subs: local_subs.clone(),
            retained: retained.clone(),
            wills: wills.clone(),
            will_coord: will_coord.clone(),
            active_sessions,
            close_semaphore: Arc::new(Semaphore::new(DEFAULT_CLOSE_CONCURRENCY)),
        });

        info!(
            "lake-broker MQTT server listening on tcp={addr} tls={tls_addr:?} ws={ws_addr:?} wss={wss_addr:?} (broker_id={}, max_connections={max_connections})",
            ctx.registry.local().broker_id
        );

        let mut accept_tasks = Vec::new();
        accept_tasks.push(spawn_tcp_accept_loop(
            listener,
            runtime.clone(),
            conn_semaphore.clone(),
            drain_notify.clone(),
            shutdown_rx.clone(),
            max_connections,
        ));

        if let (Some(tls_l), Some(acceptor)) = (extra.tls, tls_acceptor.clone()) {
            accept_tasks.push(spawn_tls_accept_loop(
                tls_l,
                acceptor,
                runtime.clone(),
                conn_semaphore.clone(),
                drain_notify.clone(),
                shutdown_rx.clone(),
                max_connections,
            ));
        }

        if let Some(ws_l) = extra.ws {
            accept_tasks.push(spawn_ws_accept_loop(
                ws_l,
                runtime.clone(),
                conn_semaphore.clone(),
                drain_notify.clone(),
                shutdown_rx.clone(),
                max_connections,
            ));
        }

        if let (Some(wss_l), Some(acceptor)) = (extra.wss, tls_acceptor) {
            accept_tasks.push(spawn_wss_accept_loop(
                wss_l,
                acceptor,
                runtime,
                conn_semaphore,
                drain_notify.clone(),
                shutdown_rx,
                max_connections,
            ));
        }

        Ok(Self {
            addr,
            tls_addr,
            ws_addr,
            wss_addr,
            ctx,
            store,
            retained,
            wills,
            owns_context: false,
            local_subs,
            will_coord,
            shutdown_tx,
            drain_notify,
            accept_tasks,
            bg_tasks,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn tls_addr(&self) -> Option<SocketAddr> {
        self.tls_addr
    }

    pub fn ws_addr(&self) -> Option<SocketAddr> {
        self.ws_addr
    }

    pub fn wss_addr(&self) -> Option<SocketAddr> {
        self.wss_addr
    }

    pub fn context(&self) -> &Arc<BrokerContext> {
        &self.ctx
    }

    pub fn state_store(&self) -> &MqttStateStore {
        &self.store
    }

    pub fn retained_store(&self) -> &Arc<RetainedStore> {
        &self.retained
    }

    pub fn will_store(&self) -> &Arc<WillStore> {
        &self.wills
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
        for h in self.accept_tasks.drain(..) {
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

/// Bind any optional TLS, WS, and WSS listeners enabled by `config`.
pub async fn bind_configured_extra_listeners(
    config: &BrokerConfig,
) -> Result<MqttExtraListeners, BrokerError> {
    let tls = if config.mqtt_tls_active() {
        Some(TcpListener::bind(&config.mqtt_tls_bind_addr()).await?)
    } else {
        None
    };
    let ws = if config.mqtt_ws_active() {
        Some(TcpListener::bind(&config.mqtt_ws_bind_addr()).await?)
    } else {
        None
    };
    let wss = if config.mqtt_wss_active() {
        Some(TcpListener::bind(&config.mqtt_wss_bind_addr()).await?)
    } else {
        None
    };
    Ok(MqttExtraListeners { tls, ws, wss })
}

fn spawn_tcp_accept_loop(
    listener: TcpListener,
    runtime: Arc<MqttRuntime>,
    conn_semaphore: Arc<Semaphore>,
    drain_notify: Arc<Notify>,
    mut shutdown_rx: watch::Receiver<bool>,
    max_connections: usize,
) -> JoinHandle<()> {
    tokio::spawn(async move {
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
                            let conn_rt = runtime.clone();
                            let conn_sd = shutdown_rx.clone();
                            let conn_notify = drain_notify.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let metrics = conn_rt.ctx.metrics.clone();
                                serve_mqtt_connection(stream, peer_addr, conn_rt, conn_sd).await;
                                if metrics.mqtt_active_connections.load(Ordering::Acquire) == 0 {
                                    conn_notify.notify_waiters();
                                }
                            });
                        }
                        Err(e) => warn!("mqtt tcp accept error: {e}"),
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

fn spawn_tls_accept_loop(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    runtime: Arc<MqttRuntime>,
    conn_semaphore: Arc<Semaphore>,
    drain_notify: Arc<Notify>,
    mut shutdown_rx: watch::Receiver<bool>,
    max_connections: usize,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let Ok(permit) = conn_semaphore.clone().try_acquire_owned() else {
                                warn!("mqtt tls connection limit ({max_connections}) reached; rejecting {peer_addr}");
                                drop(stream);
                                continue;
                            };
                            let _ = stream.set_nodelay(true);
                            let acc = acceptor.clone();
                            let conn_rt = runtime.clone();
                            let conn_sd = shutdown_rx.clone();
                            let conn_notify = drain_notify.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let metrics = conn_rt.ctx.metrics.clone();
                                match acc.accept(stream).await {
                                    Ok(tls_stream) => {
                                        let peer_cn = extract_tls_peer_cn(&tls_stream);
                                        serve_mqtt_stream(tls_stream, peer_addr, peer_cn, conn_rt, conn_sd).await;
                                    }
                                    Err(e) => debug!("mqtt tls handshake failed for {peer_addr}: {e}"),
                                }
                                if metrics.mqtt_active_connections.load(Ordering::Acquire) == 0 {
                                    conn_notify.notify_waiters();
                                }
                            });
                        }
                        Err(e) => warn!("mqtt tls accept error: {e}"),
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

fn spawn_ws_accept_loop(
    listener: TcpListener,
    runtime: Arc<MqttRuntime>,
    conn_semaphore: Arc<Semaphore>,
    drain_notify: Arc<Notify>,
    mut shutdown_rx: watch::Receiver<bool>,
    max_connections: usize,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let Ok(permit) = conn_semaphore.clone().try_acquire_owned() else {
                                warn!("mqtt ws connection limit ({max_connections}) reached; rejecting {peer_addr}");
                                drop(stream);
                                continue;
                            };
                            let _ = stream.set_nodelay(true);
                            let conn_rt = runtime.clone();
                            let conn_sd = shutdown_rx.clone();
                            let conn_notify = drain_notify.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let metrics = conn_rt.ctx.metrics.clone();
                                match WsMqttStream::accept(stream).await {
                                    Ok(ws_stream) => {
                                        serve_mqtt_stream(ws_stream, peer_addr, None, conn_rt, conn_sd).await;
                                    }
                                    Err(e) => debug!("mqtt ws handshake failed for {peer_addr}: {e}"),
                                }
                                if metrics.mqtt_active_connections.load(Ordering::Acquire) == 0 {
                                    conn_notify.notify_waiters();
                                }
                            });
                        }
                        Err(e) => warn!("mqtt ws accept error: {e}"),
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

fn spawn_wss_accept_loop(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    runtime: Arc<MqttRuntime>,
    conn_semaphore: Arc<Semaphore>,
    drain_notify: Arc<Notify>,
    mut shutdown_rx: watch::Receiver<bool>,
    max_connections: usize,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            let Ok(permit) = conn_semaphore.clone().try_acquire_owned() else {
                                warn!("mqtt wss connection limit ({max_connections}) reached; rejecting {peer_addr}");
                                drop(stream);
                                continue;
                            };
                            let _ = stream.set_nodelay(true);
                            let acc = acceptor.clone();
                            let conn_rt = runtime.clone();
                            let conn_sd = shutdown_rx.clone();
                            let conn_notify = drain_notify.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                let metrics = conn_rt.ctx.metrics.clone();
                                match acc.accept(stream).await {
                                    Ok(tls_stream) => {
                                        let peer_cn = extract_tls_peer_cn(&tls_stream);
                                        match WsMqttStream::accept(tls_stream).await {
                                            Ok(wss_stream) => {
                                                serve_mqtt_stream(wss_stream, peer_addr, peer_cn, conn_rt, conn_sd).await;
                                            }
                                            Err(e) => debug!("mqtt wss handshake failed for {peer_addr}: {e}"),
                                        }
                                    }
                                    Err(e) => debug!("mqtt wss tls handshake failed for {peer_addr}: {e}"),
                                }
                                if metrics.mqtt_active_connections.load(Ordering::Acquire) == 0 {
                                    conn_notify.notify_waiters();
                                }
                            });
                        }
                        Err(e) => warn!("mqtt wss accept error: {e}"),
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

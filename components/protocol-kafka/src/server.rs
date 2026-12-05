use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::BrokerContext;
use bytes::Bytes;
use futures_util::Future;
use futures_util::stream::{FuturesOrdered, StreamExt};
use log::{debug, info, warn};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;

use crate::codec::{FirstRead, read_first_kafka_frame, read_kafka_frame, write_kafka_frame};
use crate::dispatch::dispatch_request;

/// Maximum concurrent pipelined requests in flight per Kafka TCP connection.
const MAX_IN_FLIGHT_PER_CONN: usize = 32;
/// Maximum time `KafkaServer::stop` waits for already-admitted in-flight responses to drain (`KB-005`).
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Stateless Kafka TCP protocol server backed by [`BrokerContext`].
pub struct KafkaServer {
    addr: SocketAddr,
    ctx: Arc<BrokerContext>,
    shutdown_tx: watch::Sender<bool>,
    drain_notify: Arc<Notify>,
    accept_task: Option<JoinHandle<()>>,
    health_task: Option<JoinHandle<()>>,
}

impl KafkaServer {
    /// Bind the Kafka TCP listener, start [`BrokerContext`] using the actual bound port,
    /// optionally launch the `/healthz` + `/readyz` + `/metrics` HTTP server, and begin
    /// accepting Kafka client connections.
    pub async fn start(
        config: broker_core::config::BrokerConfig,
    ) -> Result<Self, broker_core::errors::BrokerError> {
        let listener = TcpListener::bind(&config.kafka_bind_addr()).await?;
        let addr = listener.local_addr()?;
        let health_port = config.health_port;
        let bind_ip = config.bind_ip.clone();

        let ctx = BrokerContext::start(config, addr.port()).await?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let drain_notify = Arc::new(Notify::new());

        let health_task = if health_port > 0 {
            let health_addr = format!("{bind_ip}:{health_port}");
            match broker_core::metrics::spawn_health_server(
                &health_addr,
                ctx.clone(),
                shutdown_rx.clone(),
            )
            .await
            {
                Ok(h) => Some(h),
                Err(e) => {
                    warn!("failed to bind broker health server on {health_addr}: {e}");
                    None
                }
            }
        } else {
            None
        };

        info!(
            "lake-broker Kafka TCP server listening on {addr} (broker_id={})",
            ctx.registry.local().broker_id
        );

        let accept_ctx = ctx.clone();
        let accept_notify = drain_notify.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer_addr)) => {
                                let conn_ctx = accept_ctx.clone();
                                let conn_shutdown = shutdown_rx.clone();
                                let conn_notify = accept_notify.clone();
                                tokio::spawn(async move {
                                    serve_connection(stream, peer_addr, conn_ctx, conn_shutdown, conn_notify).await;
                                });
                            }
                            Err(e) => {
                                warn!("kafka accept error: {e}");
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
            shutdown_tx,
            drain_notify,
            accept_task: Some(accept_task),
            health_task,
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn context(&self) -> &Arc<BrokerContext> {
        &self.ctx
    }

    /// Gracefully shut down (`KB-005`):
    /// 1. Stop accepting new TCP connections.
    /// 2. Drain already-admitted in-flight requests across active connections (bounded by 5s).
    /// 3. Stop coordinator sweepers and deregister broker node in MySQL.
    pub async fn stop(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(h) = self.accept_task.take() {
            let _ = h.await;
        }

        // Wait for active connection tasks to finish draining in-flight responses.
        let drain_deadline = tokio::time::Instant::now() + SHUTDOWN_DRAIN_TIMEOUT;
        while self.ctx.metrics.active_connections.load(Ordering::Acquire) > 0 {
            let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!(
                    "lake-broker shutdown drain timed out with {} active connection(s)",
                    self.ctx.metrics.active_connections.load(Ordering::Relaxed)
                );
                break;
            }
            let _ = tokio::time::timeout(remaining, self.drain_notify.notified()).await;
        }

        if let Some(h) = self.health_task.take() {
            let _ = h.await;
        }
        self.ctx.stop().await;
    }
}

type InFlightFuture = Pin<Box<dyn Future<Output = anyhow::Result<Option<Bytes>>> + Send>>;

/// Serve one Kafka client TCP connection with bounded concurrent execution (`FuturesOrdered`)
/// preserving strict FIFO response ordering on the wire.
///
/// On shutdown signal, stops reading new request frames and finishes flushing all
/// already-admitted `in_flight` responses (`KB-005`).
async fn serve_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    ctx: Arc<BrokerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
    drain_notify: Arc<Notify>,
) {
    let _ = stream.set_nodelay(true);
    ctx.metrics
        .active_connections
        .fetch_add(1, Ordering::AcqRel);
    let client_host = peer_addr.ip().to_string();
    let max_request_bytes = ctx.config.max_request_bytes;

    let (mut reader, mut writer) = stream.into_split();
    let mut in_flight: FuturesOrdered<InFlightFuture> = FuturesOrdered::new();
    let mut read_eof = *shutdown_rx.borrow();
    let mut first_read = true;
    let mut allow_forward = true;

    loop {
        if read_eof && in_flight.is_empty() {
            break;
        }

        tokio::select! {
            // Read next request frame when not draining and pipeline has capacity.
            // On the very first read of a connection, detect `INTERNAL_FORWARD_MAGIC` to cap
            // broker-to-broker coordinator forwarding to strictly 1 hop (`KB2-002`).
            frame_res = async {
                if first_read {
                    read_first_kafka_frame(&mut reader, max_request_bytes).await
                } else {
                    match read_kafka_frame(&mut reader, max_request_bytes).await {
                        Ok(Some(raw)) => Ok(FirstRead::Frame(raw)),
                        Ok(None) => Ok(FirstRead::Eof),
                        Err(e) => Err(e),
                    }
                }
            }, if !read_eof && in_flight.len() < MAX_IN_FLIGHT_PER_CONN =>
            {
                first_read = false;
                match frame_res {
                    Ok(FirstRead::ForwardedHop) => {
                        allow_forward = false;
                    }
                    Ok(FirstRead::Frame(raw)) => {
                        let req_ctx = ctx.clone();
                        let host = client_host.clone();
                        let can_fwd = allow_forward;
                        let fut: InFlightFuture = Box::pin(async move {
                            dispatch_request(&req_ctx, raw, &host, can_fwd).await
                        });
                        in_flight.push_back(fut);
                    }
                    Ok(FirstRead::Eof) => {
                        read_eof = true;
                    }
                    Err(e) => {
                        debug!("kafka connection {peer_addr} read error: {e}");
                        break;
                    }
                }
            }

            // Write completed responses in strict FIFO arrival order (continues draining during shutdown).
            Some(resp_res) = in_flight.next(), if !in_flight.is_empty() => {
                match resp_res {
                    Ok(Some(framed)) => {
                        if let Err(e) = write_kafka_frame(&mut writer, &framed).await {
                            debug!("kafka connection {peer_addr} write error: {e}");
                            break;
                        }
                    }
                    Ok(None) => {
                        // Produce with acks=0: no response frame on wire.
                    }
                    Err(e) => {
                        ctx.metrics.kafka_request_errors_total.fetch_add(1, Ordering::Relaxed);
                        warn!("kafka connection {peer_addr} protocol error: {e}");
                        break;
                    }
                }
            }

            // On shutdown, stop admitting new requests and drain remaining in-flight responses.
            _ = shutdown_rx.changed(), if !read_eof => {
                if *shutdown_rx.borrow() {
                    read_eof = true;
                }
            }
        }
    }

    if ctx
        .metrics
        .active_connections
        .fetch_sub(1, Ordering::AcqRel)
        == 1
    {
        drain_notify.notify_waiters();
    }
}

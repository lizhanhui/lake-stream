use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::BrokerContext;
use bytes::Bytes;
use futures_util::Future;
use futures_util::stream::{FuturesOrdered, StreamExt};
use log::{debug, info, warn};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::codec::{read_kafka_frame, write_kafka_frame};
use crate::dispatch::dispatch_request;

/// Maximum concurrent pipelined requests in flight per Kafka TCP connection.
const MAX_IN_FLIGHT_PER_CONN: usize = 32;

/// Stateless Kafka TCP protocol server backed by [`BrokerContext`].
pub struct KafkaServer {
    addr: SocketAddr,
    ctx: Arc<BrokerContext>,
    shutdown_tx: watch::Sender<bool>,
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

        let health_task = if health_port > 0 {
            let health_addr = format!("{bind_ip}:{health_port}");
            match broker_core::metrics::spawn_health_server(
                &health_addr,
                ctx.store.clone(),
                ctx.metrics.clone(),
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
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer_addr)) => {
                                let conn_ctx = accept_ctx.clone();
                                let conn_shutdown = shutdown_rx.clone();
                                tokio::spawn(async move {
                                    serve_connection(stream, peer_addr, conn_ctx, conn_shutdown).await;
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

    /// Gracefully shut down listeners, drain active state, and deregister broker node.
    pub async fn stop(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(h) = self.accept_task.take() {
            let _ = h.await;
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
async fn serve_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    ctx: Arc<BrokerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    ctx.metrics
        .active_connections
        .fetch_add(1, Ordering::Relaxed);
    let client_host = peer_addr.ip().to_string();
    let max_request_bytes = ctx.config.max_request_bytes;

    let (mut reader, mut writer) = stream.into_split();
    let mut in_flight: FuturesOrdered<InFlightFuture> = FuturesOrdered::new();
    let mut read_eof = false;

    loop {
        if read_eof && in_flight.is_empty() {
            break;
        }

        tokio::select! {
            // Read next request frame when pipeline has capacity.
            frame_res = read_kafka_frame(&mut reader, max_request_bytes),
                if !read_eof && in_flight.len() < MAX_IN_FLIGHT_PER_CONN =>
            {
                match frame_res {
                    Ok(Some(raw)) => {
                        let req_ctx = ctx.clone();
                        let host = client_host.clone();
                        let fut: InFlightFuture = Box::pin(async move {
                            dispatch_request(&req_ctx, raw, &host).await
                        });
                        in_flight.push_back(fut);
                    }
                    Ok(None) => {
                        read_eof = true;
                    }
                    Err(e) => {
                        debug!("kafka connection {peer_addr} read error: {e}");
                        break;
                    }
                }
            }

            // Write completed responses in strict FIFO arrival order.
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

            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
        }
    }

    ctx.metrics
        .active_connections
        .fetch_sub(1, Ordering::Relaxed);
}

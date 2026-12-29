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
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tower::ServiceExt;

use crate::codec::{DecodedItem, KafkaFrameReader, write_kafka_frame};
use crate::envelope::{ProduceEnqueueGate, api_key_label, decode_kafka_request};
use crate::errors::KafkaError;
use crate::middleware::{KafkaService, build_kafka_service};

/// Maximum concurrent pipelined requests in flight per Kafka TCP connection.
const MAX_IN_FLIGHT_PER_CONN: usize = 32;
/// Maximum time `KafkaServer::stop` waits for already-admitted in-flight responses to drain (`KB-005`).
const SHUTDOWN_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

/// Stateless Kafka TCP protocol server backed by [`BrokerContext`].
pub struct KafkaServer {
    addr: SocketAddr,
    ctx: Arc<BrokerContext>,
    owns_context: bool,
    shutdown_tx: watch::Sender<bool>,
    drain_notify: Arc<Notify>,
    accept_task: Option<JoinHandle<()>>,
}

impl KafkaServer {
    /// Standalone convenience bootstrap: binds the Kafka TCP listener, starts a dedicated
    /// [`BrokerContext`] (which owns `BrokerMesh`, `KvStore`, and `/healthz` + `/metrics`),
    /// and begins accepting Kafka client connections.
    pub async fn start(
        config: broker_core::config::BrokerConfig,
    ) -> Result<Self, broker_core::errors::BrokerError> {
        let listener = TcpListener::bind(&config.kafka_bind_addr()).await?;
        let bound_kafka_port = listener.local_addr()?.port();
        let ctx = BrokerContext::start(
            config,
            broker_core::config::BoundBrokerPorts {
                kafka_port: bound_kafka_port,
                mqtt_port: 0,
                mesh_port: 0,
            },
        )
        .await?;
        let mut srv = Self::start_with_context(listener, ctx)?;
        srv.owns_context = true;
        Ok(srv)
    }

    /// Start the Kafka TCP protocol listener over a shared [`BrokerContext`] owned by the caller
    /// (used by unified multi-protocol `lake-broker` running Kafka + MQTT symmetrically).
    pub fn start_with_context(
        listener: TcpListener,
        ctx: Arc<BrokerContext>,
    ) -> Result<Self, broker_core::errors::BrokerError> {
        let addr = listener.local_addr()?;
        let max_connections = ctx.config.max_connections.max(1);
        let max_in_flight_kib = ctx
            .config
            .max_in_flight_request_bytes
            .max(ctx.config.max_request_bytes)
            .div_ceil(1024)
            .min(u32::MAX as usize);

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let drain_notify = Arc::new(Notify::new());
        let conn_semaphore = Arc::new(Semaphore::new(max_connections));
        let in_flight_byte_semaphore = Arc::new(Semaphore::new(max_in_flight_kib));

        info!(
            "lake-broker Kafka TCP server listening on {addr} (broker_id={}, max_connections={max_connections})",
            ctx.registry.local().broker_id
        );

        let accept_ctx = ctx.clone();
        let accept_notify = drain_notify.clone();
        let kafka_service = build_kafka_service(ctx.clone());
        let accept_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer_addr)) => {
                                let Ok(conn_permit) = conn_semaphore.clone().try_acquire_owned() else {
                                    warn!("kafka connection limit ({max_connections}) reached; rejecting {peer_addr}");
                                    drop(stream);
                                    continue;
                                };
                                let conn_ctx = accept_ctx.clone();
                                let conn_svc = kafka_service.clone();
                                let conn_shutdown = shutdown_rx.clone();
                                let conn_notify = accept_notify.clone();
                                let byte_sem = in_flight_byte_semaphore.clone();
                                tokio::spawn(async move {
                                    let _permit = conn_permit;
                                    serve_connection(
                                        stream,
                                        peer_addr,
                                        ConnectionContext {
                                            ctx: conn_ctx,
                                            service: conn_svc,
                                            shutdown_rx: conn_shutdown,
                                            drain_notify: conn_notify,
                                            in_flight_byte_sem: byte_sem,
                                            max_in_flight_kib: max_in_flight_kib as u32,
                                        },
                                    )
                                    .await;
                                });
                            }
                            Err(e) => {
                                warn!("kafka accept error: {e}");
                                tokio::time::sleep(Duration::from_millis(50)).await;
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
            owns_context: false,
            shutdown_tx,
            drain_notify,
            accept_task: Some(accept_task),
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
    /// 3. If this server owns [`BrokerContext`], stop coordinator sweepers and deregister node.
    pub async fn stop(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(h) = self.accept_task.take() {
            let _ = h.await;
        }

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

        if self.owns_context {
            self.ctx.stop().await;
        }
    }
}

type InFlightFuture = Pin<Box<dyn Future<Output = crate::errors::Result<Option<Bytes>>> + Send>>;

/// Serve one Kafka client TCP connection using a cancellation-safe [`KafkaFrameReader`]
/// (`KBC-001`), incremental read buffer + partial-frame timeout + in-flight byte budget
/// (`KBC-007`), and strict FIFO response ordering (`FuturesOrdered`).
struct ConnectionContext {
    ctx: Arc<BrokerContext>,
    service: KafkaService,
    shutdown_rx: watch::Receiver<bool>,
    drain_notify: Arc<Notify>,
    in_flight_byte_sem: Arc<Semaphore>,
    max_in_flight_kib: u32,
}

async fn serve_connection(stream: TcpStream, peer_addr: SocketAddr, conn: ConnectionContext) {
    let ConnectionContext {
        ctx,
        service,
        mut shutdown_rx,
        drain_notify,
        in_flight_byte_sem,
        max_in_flight_kib,
    } = conn;
    let _ = stream.set_nodelay(true);
    ctx.metrics
        .active_connections
        .fetch_add(1, Ordering::AcqRel);
    let client_host: Arc<str> = Arc::from(peer_addr.ip().to_string());
    let max_request_bytes = ctx.config.max_request_bytes;
    let frame_read_timeout = Duration::from_millis(ctx.config.frame_read_timeout_ms);

    let (mut reader, mut writer) = stream.into_split();
    let mut frame_reader = KafkaFrameReader::new(max_request_bytes);
    let mut in_flight: FuturesOrdered<InFlightFuture> = FuturesOrdered::new();
    let mut pending_frame: Option<Bytes> = None;
    let mut read_eof = *shutdown_rx.borrow();
    let mut allow_forward = true;
    let mut fetch_rotation: usize = 0;
    let mut prev_produce_gate: Option<oneshot::Receiver<()>> = None;

    let mut enqueue_admitted = |raw: Bytes,
                                byte_permit: OwnedSemaphorePermit,
                                in_flight: &mut FuturesOrdered<InFlightFuture>,
                                allow_fwd: bool| {
        let req_ctx = ctx.clone();
        let req_svc = service.clone();
        let host = client_host.clone();
        let api_key_peek = if raw.len() >= 2 {
            Some(i16::from_be_bytes([raw[0], raw[1]]))
        } else {
            None
        };
        let rotation = if api_key_peek == Some(1) {
            let r = fetch_rotation;
            fetch_rotation = fetch_rotation.wrapping_add(1);
            r
        } else {
            0
        };
        let produce_gate = if api_key_peek == Some(0) {
            let (release, next_wait) = oneshot::channel();
            let wait = prev_produce_gate.replace(next_wait);
            Some(ProduceEnqueueGate { wait, release })
        } else {
            None
        };
        let fut: InFlightFuture = Box::pin(async move {
            let _permit = byte_permit;
            let decoded = match decode_kafka_request(raw, host, allow_fwd, rotation, produce_gate) {
                Ok(req) => req,
                Err(err @ KafkaError::UnsupportedVersion { api_key, .. }) => {
                    req_ctx
                        .metrics
                        .add_ticker(&req_ctx.metrics.kafka_requests_total, 1);
                    req_ctx.metrics.record_kafka_request(
                        api_key_label(api_key),
                        crate::error_codes::UNSUPPORTED_VERSION,
                        None,
                    );
                    return Err(err);
                }
                Err(err) => return Err(err),
            };
            let resp = req_svc.oneshot(decoded).await?;
            resp.into_wire_bytes()
        });
        in_flight.push_back(fut);
    };

    'conn: loop {
        // 1. Synchronously drain complete frames already buffered in `frame_reader` while permits are available.
        while !read_eof && pending_frame.is_none() && in_flight.len() < MAX_IN_FLIGHT_PER_CONN {
            match frame_reader.try_decode() {
                Ok(Some(DecodedItem::ForwardedHop)) => {
                    allow_forward = false;
                }
                Ok(Some(DecodedItem::Frame(raw))) => {
                    let req_kib = (raw.len().div_ceil(1024) as u32).clamp(1, max_in_flight_kib);
                    match in_flight_byte_sem.clone().try_acquire_many_owned(req_kib) {
                        Ok(permit) => {
                            enqueue_admitted(raw, permit, &mut in_flight, allow_forward);
                        }
                        Err(tokio::sync::TryAcquireError::NoPermits) => {
                            pending_frame = Some(raw);
                            break;
                        }
                        Err(tokio::sync::TryAcquireError::Closed) => break 'conn,
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    debug!("kafka connection {peer_addr} frame decode error: {e}");
                    break 'conn;
                }
            }
        }

        if read_eof && in_flight.is_empty() {
            break;
        }

        let can_read_socket =
            !read_eof && pending_frame.is_none() && in_flight.len() < MAX_IN_FLIGHT_PER_CONN;
        if can_read_socket {
            frame_reader.arm_partial_timer_if_buffered();
        } else {
            frame_reader.pause_partial_timer();
        }
        let partial_deadline = if can_read_socket {
            frame_reader.partial_deadline(frame_read_timeout)
        } else {
            None
        };

        tokio::select! {
            // Acquire byte-budget permit for a decoded `pending_frame` concurrently alongside
            // `in_flight.next()` so already-admitted requests continue draining and releasing
            // permits without self-deadlocking the connection or broker.
            permit_res = async {
                let req_kib = pending_frame
                    .as_ref()
                    .map(|b| (b.len().div_ceil(1024) as u32).clamp(1, max_in_flight_kib))
                    .unwrap_or(1);
                in_flight_byte_sem.clone().acquire_many_owned(req_kib).await
            }, if !read_eof && pending_frame.is_some() && in_flight.len() < MAX_IN_FLIGHT_PER_CONN => {
                match permit_res {
                    Ok(permit) => {
                        let raw = pending_frame.take().expect("pending_frame present");
                        enqueue_admitted(raw, permit, &mut in_flight, allow_forward);
                    }
                    Err(_) => break 'conn,
                }
            }

            // Cancellation-safe socket read into `frame_reader`'s persistent BytesMut (`KBC-001`).
            read_res = frame_reader.read_more(&mut reader), if can_read_socket => {
                match read_res {
                    Ok(0) => {
                        if frame_reader.has_partial_bytes() {
                            debug!("kafka connection {peer_addr} closed mid-frame");
                        }
                        read_eof = true;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        debug!("kafka connection {peer_addr} read error: {e}");
                        break 'conn;
                    }
                }
            }

            // Slowloris partial-frame timeout (`KBC-007`), active only when waiting on client bytes.
            _ = async {
                if let Some(dl) = partial_deadline {
                    tokio::time::sleep_until(dl).await;
                } else {
                    std::future::pending::<()>().await;
                }
            }, if can_read_socket && partial_deadline.is_some() => {
                warn!("kafka connection {peer_addr} partial frame read timed out after {frame_read_timeout:?}");
                break 'conn;
            }

            // Write completed responses in strict FIFO arrival order (continues draining during shutdown).
            Some(resp_res) = in_flight.next(), if !in_flight.is_empty() => {
                match resp_res {
                    Ok(Some(framed)) => {
                        if let Err(e) = write_kafka_frame(&mut writer, &framed).await {
                            debug!("kafka connection {peer_addr} write error: {e}");
                            break 'conn;
                        }
                    }
                    Ok(None) => {
                        // Produce with acks=0: no response frame on wire.
                    }
                    Err(e) => {
                        ctx.metrics
                            .add_ticker(&ctx.metrics.kafka_request_errors_total, 1);
                        warn!("kafka connection {peer_addr} protocol error: {e}");
                        break 'conn;
                    }
                }
            }

            // On shutdown, stop admitting new requests and drain remaining in-flight responses.
            _ = shutdown_rx.changed(), if !read_eof => {
                if *shutdown_rx.borrow() {
                    pending_frame = None;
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

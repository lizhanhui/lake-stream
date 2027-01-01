use std::cell::RefCell;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt::Write;
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use broker_core::BrokerContext;
use bytes::Bytes;
use http::{HeaderMap, Request, Response, Version, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use rustls::{ServerConfig, crypto::aws_lc_rs};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsAcceptor;
use tracing::Instrument;
use uuid::Uuid;

use crate::{AllowAllProvider, Error, PolicyProvider, Result, SqsContext, codec};

mod readiness;

#[cfg(test)]
mod tests;

const MAX_CONNECTIONS: usize = 2048;
const MAX_HEADERS: usize = 32 * 1024;
const MAX_REQUEST: usize = 8 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(10);
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct SqsServer {
    addr: SocketAddr,
    context: Arc<SqsContext>,
    worker: AsyncMutex<Option<JoinHandle<()>>>,
}

impl SqsServer {
    pub async fn start_with_context(
        listener: TcpListener,
        broker: Arc<BrokerContext>,
    ) -> io::Result<Self> {
        Self::start_with_provider(listener, broker, Arc::new(AllowAllProvider)).await
    }

    pub async fn start_with_provider(
        listener: TcpListener,
        broker: Arc<BrokerContext>,
        provider: Arc<dyn PolicyProvider>,
    ) -> io::Result<Self> {
        broker.config.validate()?;
        let context = SqsContext::from_context(&broker, provider)
            .map_err(|_| io::Error::other("invalid SQS settings, storage or credentials"))?;
        Self::start_endpoint(listener, context, Some(broker)).await
    }

    pub(crate) async fn start_endpoint(
        listener: TcpListener,
        context: Arc<SqsContext>,
        broker: Option<Arc<BrokerContext>>,
    ) -> io::Result<Self> {
        let addr = listener.local_addr()?;
        let config = &context.config;
        let tls = tls_acceptor(
            addr,
            config.development_http,
            config.tls_cert.as_deref(),
            config.tls_key.as_deref(),
        )
        .await?;
        if let Some(broker) = &broker {
            broker.register_sqs_health(context.clone())?;
            let peer_ctx = context.clone();
            broker
                .sqs_peer_rpc()
                .register_handler(Arc::new(move |payload, deadline_ms| {
                    let ctx = peer_ctx.clone();
                    Box::pin(async move { ctx.handle_forwarded(payload, deadline_ms).await })
                }));
        }
        let worker = tokio::spawn(run(listener, tls, context.clone(), broker));
        Ok(Self {
            addr,
            context,
            worker: AsyncMutex::new(Some(worker)),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn stop(&self) {
        if let Some(peer) = &self.context.peer_rpc {
            peer.clear_handler();
        }
        self.context.set_ready(false);
        self.context.shutdown.cancel();
        // Concurrent callers must all wait until the same drain has finished.
        let mut worker = self.worker.lock().await;
        if let Some(task) = worker.as_mut() {
            if task.await.is_err() {
                log::error!("SQS server task failed");
            }
            *worker = None;
        }
    }
}

impl Drop for SqsServer {
    fn drop(&mut self) {
        self.context.set_ready(false);
        self.context.shutdown.cancel();
    }
}

async fn tls_acceptor(
    addr: SocketAddr,
    development_http: bool,
    cert: Option<&str>,
    key: Option<&str>,
) -> io::Result<Option<TlsAcceptor>> {
    let (cert, key) = match (development_http, cert, key) {
        (true, None, None) if addr.ip().is_loopback() => return Ok(None),
        (false, Some(cert), Some(key)) => (cert, key),
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SQS requires TLS or explicit loopback development HTTP",
            ));
        }
    };
    let invalid = |_| io::Error::new(io::ErrorKind::InvalidData, "invalid SQS TLS material");
    let cert = tokio::fs::read(cert).await?;
    let certs = CertificateDer::pem_slice_iter(&cert)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(invalid)?;
    let key = PrivateKeyDer::from_pem_slice(&tokio::fs::read(key).await?).map_err(invalid)?;
    let mut config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "invalid SQS certificate or key")
        })?;
    config.alpn_protocols.push(b"http/1.1".to_vec());
    Ok(Some(TlsAcceptor::from(Arc::new(config))))
}

struct Endpoint {
    context: Arc<SqsContext>,
    inbound: Semaphore,
    outbound: Arc<Semaphore>,
}

async fn run(
    listener: TcpListener,
    tls: Option<TlsAcceptor>,
    context: Arc<SqsContext>,
    broker: Option<Arc<BrokerContext>>,
) {
    // Leave 16 MiB of the 256 MiB budget for maintenance; requests cannot starve replies.
    let endpoint = Arc::new(Endpoint {
        inbound: Semaphore::new(crate::INBOUND),
        outbound: context.outbound.clone(),
        context: context.clone(),
    });
    let mut workers = JoinSet::new();
    let maintenance = context.clone();
    let maintenance_id = workers
        .spawn(async move {
            if let Some(broker) = broker {
                tokio::select! {
                    _ = maintenance.maintain() => (),
                    _ = readiness::monitor(&broker, &maintenance) => (),
                }
            } else {
                maintenance.maintain().await;
            }
        })
        .id();
    loop {
        tokio::select! {
            biased;
            _ = context.shutdown.cancelled() => break,
            joined = workers.join_next_with_id() => {
                let id = match joined {
                    Some(Ok((id, ()))) => id,
                    Some(Err(err)) => {
                        log::error!("SQS worker failed");
                        err.id()
                    }
                    None => break,
                };
                if id == maintenance_id {
                    log::error!("SQS maintenance stopped unexpectedly");
                    break;
                }
            }
            accepted = listener.accept(), if workers.len() <= MAX_CONNECTIONS => {
                let Ok((stream, _)) = accepted else {
                    log::warn!("SQS accept failed");
                    sleep(Duration::from_millis(100)).await;
                    continue;
                };
                let tls = tls.clone();
                let endpoint = endpoint.clone();
                workers.spawn(async move {
                    if let Some(acceptor) = tls {
                        let handshake = tokio::select! {
                            _ = endpoint.context.shutdown.cancelled() => return,
                            result = timeout(READ_TIMEOUT, acceptor.accept(stream)) => result,
                        };
                        if let Ok(Ok(stream)) = handshake {
                            serve(stream, endpoint).await;
                        }
                    } else {
                        serve(stream, endpoint).await;
                    }
                });
            }
        }
    }
    drop(listener);
    context.set_ready(false);
    context.shutdown.cancel();
    if timeout(DRAIN_TIMEOUT, async {
        while workers.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        workers.shutdown().await;
    }
}

async fn serve(stream: impl AsyncRead + AsyncWrite + Unpin, endpoint: Arc<Endpoint>) {
    let service = service_fn(|request| endpoint.request(request));
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(READ_TIMEOUT)
        .max_buf_size(MAX_HEADERS)
        .serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        _ = endpoint.context.shutdown.cancelled() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
        _ = &mut connection => {}
    }
}

impl Endpoint {
    async fn request(
        &self,
        request: Request<Incoming>,
    ) -> std::result::Result<Response<Full<Bytes>>, Infallible> {
        let xml = codec::is_xml(request.method(), request.headers());
        let mut audit = Audit::new(&self.context.metrics, xml);
        let span = tracing::info_span!("sqs.request", request_id = %audit.id);
        let state = RequestState::new(self.outbound.clone());
        REQUEST
            .scope(
                state,
                async move {
                    let result = self.dispatch(request, &mut audit).await;
                    let mut error = result.as_ref().err().copied();
                    let mut response = codec::encode(xml, &audit.action, &audit.id, result);
                    if error.is_none()
                        && let Err(err) = reserve_response(response.body().len())
                    {
                        error = Some(err);
                        response = codec::encode(xml, &audit.action, &audit.id, Err(err));
                    }
                    if !audit.body_read {
                        response.headers_mut().insert(
                            header::CONNECTION,
                            header::HeaderValue::from_static("close"),
                        );
                    }
                    audit.outcome = error.map_or("success", |err| err.code());
                    audit.status = response.status().as_u16();
                    audit.code = error.map_or(0, audit_code);
                    audit.sent = response.body().len();
                    drop(audit);
                    Ok(response.map(|bytes| Full::new(hold_response(bytes))))
                }
                .instrument(span),
            )
            .await
    }

    async fn dispatch(&self, request: Request<Incoming>, audit: &mut Audit<'_>) -> Result<Value> {
        if !self.context.ready() || self.context.shutdown.is_cancelled() {
            return Err(Error::ServiceUnavailable);
        }
        let (parts, body) = request.into_parts();
        if parts.version != Version::HTTP_11 || parts.uri.authority().is_some() {
            return Err(Error::InvalidParameterValue);
        }
        let length = content_length(&parts.headers)?;
        // Retain the raw bytes and account for a decoded copy throughout dispatch.
        let _permit = self
            .inbound
            .try_acquire_many((length * 2) as u32)
            .map_err(|_| Error::RequestThrottled)?;
        let body = tokio::select! {
            _ = self.context.shutdown.cancelled() => return Err(Error::ServiceUnavailable),
            result = timeout(READ_TIMEOUT, read_body(body, length)) => {
                result.map_err(|_| Error::InvalidParameterValue)??
            }
        };
        audit.body_read = true;
        audit.received = body.len();
        if !self.context.ready() || self.context.shutdown.is_cancelled() {
            return Err(Error::ServiceUnavailable);
        }
        self.context
            .handle(
                &parts.method,
                &parts.uri,
                &parts.headers,
                &body,
                &mut audit.action,
            )
            .await
    }
}

fn content_length(headers: &HeaderMap) -> Result<usize> {
    // Streaming signatures and transfer codings are not part of this profile.
    if headers.contains_key(header::TRANSFER_ENCODING)
        || headers.get_all(header::CONTENT_LENGTH).iter().count() > 1
        || headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(Error::InvalidParameterValue);
    }
    let Some(length) = headers.get(header::CONTENT_LENGTH) else {
        return Ok(0);
    };
    length
        .to_str()
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|length| *length <= MAX_REQUEST)
        .ok_or(Error::InvalidParameterValue)
}

async fn read_body(mut body: impl Body<Data = Bytes> + Unpin, length: usize) -> Result<Vec<u8>> {
    let mut data = Vec::with_capacity(length);
    while let Some(frame) = body.frame().await {
        let chunk = frame
            .map_err(|_| Error::InvalidParameterValue)?
            .into_data()
            .map_err(|_| Error::InvalidParameterValue)?;
        if chunk.len() > length - data.len() {
            return Err(Error::InvalidParameterValue);
        }
        data.extend_from_slice(&chunk);
    }
    if data.len() != length || str::from_utf8(&data).is_err() {
        return Err(Error::InvalidParameterValue);
    }
    Ok(data)
}

struct RequestState {
    pool: Arc<Semaphore>,
    reserved: RefCell<Option<OwnedSemaphorePermit>>,
    account: RefCell<Option<Arc<Semaphore>>>,
    account_reserved: RefCell<Option<OwnedSemaphorePermit>>,
    scope: RefCell<Option<String>>,
}

impl RequestState {
    fn new(pool: Arc<Semaphore>) -> Self {
        Self {
            pool,
            reserved: RefCell::new(None),
            account: RefCell::new(None),
            account_reserved: RefCell::new(None),
            scope: RefCell::new(None),
        }
    }
}

tokio::task_local! {
    static REQUEST: RequestState;
}

pub(crate) fn authorized_scope(scope: &str) {
    let _ = REQUEST.try_with(|state| state.scope.replace(Some(scope.to_owned())));
}

pub(crate) fn account_response(pool: Arc<Semaphore>) -> Result<()> {
    let _ = REQUEST.try_with(|state| state.account.replace(Some(pool)));
    reserve_response(4096)
}

/// Run a forwarded peer-RPC handler inside a real `REQUEST` response-reservation scope
/// backed by both the executing broker's global and account outbound byte budgets.
pub(crate) async fn scope_forwarded_response<F: std::future::Future>(
    global_outbound: Arc<Semaphore>,
    account_outbound: Arc<Semaphore>,
    fut: F,
) -> F::Output {
    let state = RequestState::new(global_outbound);
    state.account.replace(Some(account_outbound));
    REQUEST.scope(state, fut).await
}

/// True when the current HTTP request scope has at least `min_bytes` available in both
/// global and account outbound response budgets (prevents forwarding a ReceiveMessage when
/// the ingress broker lacks headroom to buffer the returned payload).
pub(crate) fn has_outbound_headroom(min_bytes: usize) -> bool {
    REQUEST
        .try_with(|state| {
            let global_ok = state.pool.available_permits() >= min_bytes;
            let acct_ok = state
                .account
                .borrow()
                .as_ref()
                .is_none_or(|a| a.available_permits() >= min_bytes);
            global_ok && acct_ok
        })
        .unwrap_or(true)
}

// A speculative retry reuses the previous high-water reservation, not a second allocation.
pub(crate) fn reserve_response(bytes: usize) -> Result<()> {
    REQUEST
        .try_with(|state| {
            let mut reserved = state.reserved.borrow_mut();
            let held = reserved
                .as_ref()
                .map_or(0, OwnedSemaphorePermit::num_permits);
            if bytes > held {
                let additional = (bytes - held)
                    .try_into()
                    .map_err(|_| Error::RequestThrottled)?;
                let account = state
                    .account
                    .borrow()
                    .as_ref()
                    .map(|pool| {
                        pool.clone()
                            .try_acquire_many_owned(additional)
                            .map_err(|_| Error::RequestThrottled)
                    })
                    .transpose()?;
                let permit = state
                    .pool
                    .clone()
                    .try_acquire_many_owned(additional)
                    .map_err(|_| Error::RequestThrottled)?;
                if let Some(account) = account {
                    let mut held = state.account_reserved.borrow_mut();
                    if let Some(previous) = held.as_mut() {
                        previous.merge(account);
                    } else {
                        *held = Some(account);
                    }
                }
                if let Some(previous) = reserved.as_mut() {
                    previous.merge(permit);
                } else {
                    *reserved = Some(permit);
                }
            }
            Ok(())
        })
        .unwrap_or(Ok(()))
}

struct ReservedBody {
    bytes: Bytes,
    _permit: OwnedSemaphorePermit,
    _account: Option<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for ReservedBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn hold_response(bytes: Bytes) -> Bytes {
    match REQUEST.with(|state| state.reserved.take()) {
        Some(permit) => Bytes::from_owner(ReservedBody {
            bytes,
            _permit: permit,
            _account: REQUEST.with(|state| state.account_reserved.take()),
        }),
        None => bytes,
    }
}

#[derive(Default)]
pub(crate) struct Metrics {
    counters: Mutex<BTreeMap<(String, &'static str, &'static str), Counters>>,
}

#[derive(Default)]
struct Counters {
    requests: u64,
    micros: u128,
    received: usize,
    sent: usize,
}

impl Metrics {
    pub(crate) fn render(&self) -> String {
        let mut text = String::new();
        let counters = self.counters.lock().unwrap();
        for ((action, codec, result), counts) in counters.iter() {
            let labels = format!("action=\"{action}\",codec=\"{codec}\",result=\"{result}\"");
            let _ = writeln!(text, "sqs_requests_total{{{labels}}} {}", counts.requests);
            let _ = writeln!(
                text,
                "sqs_request_duration_seconds_sum{{{labels}}} {}",
                counts.micros as f64 / 1e6
            );
            let _ = writeln!(
                text,
                "sqs_request_duration_seconds_count{{{labels}}} {}",
                counts.requests
            );
            let _ = writeln!(
                text,
                "sqs_request_bytes_total{{{labels}}} {}",
                counts.received
            );
            let _ = writeln!(text, "sqs_response_bytes_total{{{labels}}} {}", counts.sent);
        }
        text
    }
}

// Persistent audit IDs: allocate new numbers rather than renumbering existing errors.
fn audit_code(error: Error) -> i16 {
    match error {
        Error::Conflict => 1000,
        Error::AccessDenied => 1001,
        Error::InvalidSignatureException => 1002,
        Error::SignatureDoesNotMatch => 1003,
        Error::InvalidClientTokenId => 1004,
        Error::MissingAuthenticationToken => 1005,
        Error::RequestExpired => 1006,
        Error::InvalidParameterValue => 1007,
        Error::MissingParameter => 1008,
        Error::InvalidAction => 1009,
        Error::UnsupportedOperation => 1010,
        Error::InternalFailure => 1011,
        Error::ServiceUnavailable => 1012,
        Error::RequestThrottled => 1013,
        Error::InvalidAddress => 1014,
        Error::SerializationException => 1015,
        Error::InvalidSecurity => 1016,
        Error::QueueDoesNotExist => 1017,
        Error::QueueNameExists => 1018,
        Error::QueueDeletedRecently => 1019,
        Error::PurgeQueueInProgress => 1020,
        Error::InvalidAttributeName => 1021,
        Error::InvalidAttributeValue => 1022,
        Error::ReceiptHandleIsInvalid => 1023,
        Error::MessageNotInflight => 1024,
        Error::OverLimit => 1025,
        Error::InvalidMessageContents => 1026,
        Error::EmptyBatchRequest => 1027,
        Error::TooManyEntriesInBatchRequest => 1028,
        Error::BatchEntryIdsNotDistinct => 1029,
        Error::InvalidBatchEntryId => 1030,
        Error::BatchRequestTooLong => 1031,
        Error::InvalidNextToken => 1032,
        Error::ExpiredToken => 1033,
        Error::InvalidToken => 1034,
        Error::IncompleteSignature => 1035,
        Error::InvalidBatchEntryIdException => 1036,
    }
}

struct Audit<'a> {
    metrics: &'a Metrics,
    start: Instant,
    id: String,
    codec: &'static str,
    action: String,
    outcome: &'static str,
    status: u16,
    code: i16,
    received: usize,
    sent: usize,
    body_read: bool,
}

impl<'a> Audit<'a> {
    fn new(metrics: &'a Metrics, xml: bool) -> Self {
        Self {
            metrics,
            start: Instant::now(),
            id: Uuid::new_v4().to_string(),
            codec: if xml { "xml" } else { "json" },
            action: String::new(),
            outcome: "cancelled",
            status: 499,
            code: -1,
            received: 0,
            sent: 0,
            body_read: false,
        }
    }
}

impl Drop for Audit<'_> {
    fn drop(&mut self) {
        // The dispatcher publishes only recognized action names and authorized scope.
        if self.action.is_empty() {
            self.action = "unknown".to_owned();
        }
        let scope = REQUEST.try_with(|state| state.scope.take()).ok().flatten();
        let elapsed = self.start.elapsed().as_micros();
        log::info!(target: "sqs.audit", "request_id={} action={} scope={:?} codec={} result={} status={} code={} duration_us={}",
            self.id, self.action, scope.as_deref().unwrap_or("-"), self.codec, self.outcome, self.status, self.code, elapsed);
        let key = (mem::take(&mut self.action), self.codec, self.outcome);
        let mut counters = self.metrics.counters.lock().unwrap();
        let counts = counters.entry(key).or_default();
        counts.requests += 1;
        counts.micros += elapsed;
        counts.received += self.received;
        counts.sent += self.sent;
    }
}

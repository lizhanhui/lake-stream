//! Background S3 flusher: uploads sealed extents to S3.
//!
//! Runs as a background tokio task, receiving [`FlushRequest`]s from the seal
//! path. Each request triggers an encode + upload of the sealed extent data.
//! On successful upload, notifies SM via `ExtentUpdate::Flushed`.
//!
//! On graceful shutdown (`SIGTERM`), finishes any in-flight upload and drains
//! remaining queued requests up to a configurable grace timeout before exiting.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::types::{Epoch, ExtentId, StreamId};
use fastrace::Span;
use fastrace::collector::SpanContext;
use fastrace::future::FutureExt;
use log::{info, warn};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

use crate::s3::S3Client;
use crate::s3_codec::{Compression, ExtentFlushSnapshot, s3_key};
use crate::store::{ExtentNodeStore, ExtentUpdate};

/// Maximum backoff delay between S3 upload retries (30 seconds).
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Initial backoff delay for S3 upload retries (200 milliseconds).
const INITIAL_RETRY_DELAY: Duration = Duration::from_millis(200);

/// A request to flush a sealed extent to S3.
#[derive(Debug, Clone)]
pub struct FlushRequest {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    /// Creation epoch of the extent being flushed.
    pub epoch: Epoch,
    /// When `true` (SM-directed DR / `Panic` peer offload `FlushExtent`),
    /// perform an S3 `exists()` HEAD check even on attempt 1 so peers skip
    /// redundant encode/PUT if the Primary already uploaded the canonical object.
    pub check_exists_before_put: bool,
}

/// Abstract S3 uploader trait so `s3_flusher` shutdown/drain logic can be
/// unit-tested with deterministic mock uploaders.
trait S3Uploader: Send + Sync + 'static {
    fn bucket(&self) -> &str;
    fn namespace(&self) -> &str;
    fn compression(&self) -> Compression;
    /// Per-attempt timeout bounding both `exists()` and `upload()` in steady state (`CARBON-008`).
    fn attempt_timeout(&self) -> Duration {
        Duration::from_secs(common::config::DEFAULT_S3_OPERATION_ATTEMPT_TIMEOUT_SECS)
    }
    fn exists(&self, key: &str) -> impl Future<Output = bool> + Send;
    fn upload(&self, key: &str, data: Bytes) -> impl Future<Output = Result<(), String>> + Send;
}

impl S3Uploader for S3Client {
    fn bucket(&self) -> &str {
        S3Client::bucket(self)
    }

    fn namespace(&self) -> &str {
        S3Client::namespace(self)
    }

    fn compression(&self) -> Compression {
        S3Client::compression(self)
    }

    fn attempt_timeout(&self) -> Duration {
        S3Client::attempt_timeout(self)
    }

    async fn exists(&self, key: &str) -> bool {
        S3Client::exists(self, key).await
    }

    async fn upload(&self, key: &str, data: Bytes) -> Result<(), String> {
        S3Client::upload(self, key, data)
            .await
            .map_err(|e| format!("{e:?}"))
    }
}

/// Background S3 flusher task.
///
/// Receives sealed extent notifications and uploads up to `concurrency` extents
/// to S3 in parallel with retry. When `shutdown_rx` fires with an optional shared
/// `Instant` deadline (or `None` to fall back to `Instant::now() + shutdown_timeout`),
/// finishes in-flight uploads and drains queued requests within that single deadline.
pub async fn run(
    s3_client: Arc<S3Client>,
    store: Arc<ExtentNodeStore>,
    flush_rx: mpsc::Receiver<FlushRequest>,
    shutdown_rx: oneshot::Receiver<Option<Instant>>,
    shutdown_timeout: Duration,
    concurrency: usize,
) {
    run_with_uploader(
        s3_client,
        store,
        flush_rx,
        shutdown_rx,
        shutdown_timeout,
        concurrency,
    )
    .await;
}

fn spawn_flush_task<U: S3Uploader>(
    in_flight: &mut JoinSet<bool>,
    permit: OwnedSemaphorePermit,
    uploader: Arc<U>,
    store: Arc<ExtentNodeStore>,
    req: FlushRequest,
    deadline_rx: watch::Receiver<Option<Instant>>,
) {
    in_flight.spawn(async move {
        let _permit = permit;
        struct InFlightGuard(Arc<ExtentNodeStore>);
        impl Drop for InFlightGuard {
            fn drop(&mut self) {
                self.0
                    .metrics
                    .s3_flushes_in_flight
                    .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        store
            .metrics
            .s3_flushes_in_flight
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let _guard = InFlightGuard(Arc::clone(&store));
        let span = Span::root("s3.flush_extent", SpanContext::random())
            .with_property(|| ("stream.id", req.stream_id.to_string()))
            .with_property(|| ("extent.id", req.extent_id.to_string()))
            .with_property(|| ("span.kind", "internal"));
        flush(uploader.as_ref(), &store, &req, deadline_rx)
            .in_span(span)
            .await
    });
}

async fn run_with_uploader<U: S3Uploader>(
    uploader: Arc<U>,
    store: Arc<ExtentNodeStore>,
    mut flush_rx: mpsc::Receiver<FlushRequest>,
    mut shutdown_rx: oneshot::Receiver<Option<Instant>>,
    shutdown_timeout: Duration,
    concurrency: usize,
) {
    let concurrency = concurrency.max(1);
    info!("S3 flusher started (concurrency={concurrency})");

    let sem = Arc::new(Semaphore::new(concurrency));
    let (deadline_tx, deadline_rx) = watch::channel::<Option<Instant>>(None);
    let mut in_flight: JoinSet<bool> = JoinSet::new();
    let mut shutdown_deadline: Option<Instant> = None;

    loop {
        // Reap any already-completed tasks before acquiring a permit.
        while in_flight.try_join_next().is_some() {}

        let permit = tokio::select! {
            biased;
            res = &mut shutdown_rx => {
                let deadline = res
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| Instant::now() + shutdown_timeout);
                info!(
                    "S3 flusher received shutdown signal; draining in-flight and queued flushes (remaining={:?})",
                    deadline.saturating_duration_since(Instant::now())
                );
                let _ = deadline_tx.send(Some(deadline));
                shutdown_deadline = Some(deadline);
                break;
            }
            Some(_) = in_flight.join_next(), if !in_flight.is_empty() => {
                continue;
            }
            permit = sem.clone().acquire_owned() => permit.expect("semaphore closed"),
        };

        tokio::select! {
            biased;
            maybe_req = flush_rx.recv() => {
                match maybe_req {
                    Some(req) => {
                        spawn_flush_task(
                            &mut in_flight,
                            permit,
                            Arc::clone(&uploader),
                            Arc::clone(&store),
                            req,
                            deadline_rx.clone(),
                        );
                    }
                    None => {
                        drop(permit);
                        info!("S3 flusher channel closed; awaiting in-flight flushes");
                        break;
                    }
                }
            }
            res = &mut shutdown_rx => {
                drop(permit);
                let deadline = res
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| Instant::now() + shutdown_timeout);
                info!(
                    "S3 flusher received shutdown signal; draining in-flight and queued flushes (remaining={:?})",
                    deadline.saturating_duration_since(Instant::now())
                );
                let _ = deadline_tx.send(Some(deadline));
                shutdown_deadline = Some(deadline);
                break;
            }
        }
    }

    if let Some(deadline) = shutdown_deadline {
        drain_remaining(
            uploader,
            store,
            &mut flush_rx,
            &sem,
            &mut in_flight,
            deadline_rx,
            deadline,
        )
        .await;
    } else {
        while in_flight.join_next().await.is_some() {}
    }

    info!("S3 flusher stopped");
}

/// Drain all already-queued and in-flight flush requests concurrently until
/// empty or `deadline` expires.
async fn drain_remaining<U: S3Uploader>(
    uploader: Arc<U>,
    store: Arc<ExtentNodeStore>,
    flush_rx: &mut mpsc::Receiver<FlushRequest>,
    sem: &Arc<Semaphore>,
    in_flight: &mut JoinSet<bool>,
    deadline_rx: watch::Receiver<Option<Instant>>,
    deadline: Instant,
) {
    let mut queued_spawned = 0usize;

    while let Ok(req) = flush_rx.try_recv() {
        if Instant::now() >= deadline {
            let mut dropped = 1usize;
            while flush_rx.try_recv().is_ok() {
                dropped += 1;
            }
            warn!(
                "S3 flusher shutdown grace timeout expired with {dropped} queued flush(es) remaining"
            );
            break;
        }

        match tokio::time::timeout_at(deadline, sem.clone().acquire_owned()).await {
            Ok(Ok(permit)) => {
                spawn_flush_task(
                    in_flight,
                    permit,
                    Arc::clone(&uploader),
                    Arc::clone(&store),
                    req,
                    deadline_rx.clone(),
                );
                queued_spawned += 1;
            }
            _ => {
                let mut dropped = 1usize;
                while flush_rx.try_recv().is_ok() {
                    dropped += 1;
                }
                warn!(
                    "S3 flusher shutdown grace timeout expired while waiting for flush slot ({dropped} queued flush(es) remaining)"
                );
                break;
            }
        }
    }

    let mut completed = 0usize;
    while !in_flight.is_empty() {
        match tokio::time::timeout_at(deadline, in_flight.join_next()).await {
            Ok(Some(Ok(true))) => completed += 1,
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {
                warn!(
                    "S3 flusher shutdown grace timeout expired with {} in-flight flush(es) remaining",
                    in_flight.len()
                );
                in_flight.abort_all();
                break;
            }
        }
    }

    if completed > 0 || queued_spawned > 0 {
        info!(
            "S3 flusher shutdown drain completed ({completed} flush(es) completed, {queued_spawned} queued dispatched)"
        );
    }
}

/// Encode and upload a single sealed extent to S3 with retry.
///
/// Returns `true` if the extent was processed (uploaded, skipped, or already evicted),
/// or `false` if the shutdown grace deadline expired before upload succeeded.
async fn flush<U: S3Uploader>(
    uploader: &U,
    store: &ExtentNodeStore,
    req: &FlushRequest,
    mut deadline_rx: watch::Receiver<Option<Instant>>,
) -> bool {
    // RAII guard ensures `Stream::finish_flush` always runs even on early return,
    // cancellation, or panic so `flush_in_progress` can never leak (#4).
    struct FinishFlushGuard<'a> {
        store: &'a ExtentNodeStore,
        stream_id: StreamId,
        extent_id: ExtentId,
    }
    impl Drop for FinishFlushGuard<'_> {
        fn drop(&mut self) {
            if let Some(s) = self.store.streams.pin().get(&self.stream_id) {
                s.finish_flush(self.extent_id);
            }
        }
    }
    let _finish_guard = FinishFlushGuard {
        store,
        stream_id: req.stream_id,
        extent_id: req.extent_id,
    };

    // Capture a lightweight zero-copy snapshot under `stream.inner.read()` (~20 µs),
    // release the lock immediately, and run the CPU/memory-heavy S3 encoding + CRC32
    // on Tokio's blocking pool so async worker threads and rollovers are never stalled.
    let snapshot = {
        let guard = store.streams.pin();
        let stream = match guard.get(&req.stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "flush: stream {} not found, skipping extent {}",
                    req.stream_id, req.extent_id,
                );
                return true;
            }
        };
        match stream.with_extent(req.extent_id, |ext| {
            ExtentFlushSnapshot::from_extent(req.stream_id, ext, req.end_offset)
        }) {
            Some(snapshot) => {
                let ps = if snapshot.offset_span > 0 {
                    stream.encode_producer_state_snapshot(
                        Some(snapshot.actual_end_offset),
                        crate::producer_state::unix_now_ms(),
                        store.producer_id_expiration_ms(),
                    )
                } else {
                    None
                };
                snapshot.with_producer_state(ps)
            }
            None => {
                warn!(
                    "flush: extent {} not found on stream {}, may have been evicted",
                    req.extent_id, req.stream_id,
                );
                return true;
            }
        }
    };

    let actual_end_offset = snapshot.actual_end_offset;
    let first_timestamp_ms = snapshot.first_timestamp_ms;
    let max_timestamp_ms = snapshot.max_timestamp_ms;
    let is_canonical = actual_end_offset == req.end_offset;

    // CARBON-016: If this is a partial DR upload (`actual_end_offset < req.end_offset`)
    // and we already uploaded this exact partial frontier to S3, skip CPU encoding and
    // redundant S3 PUTs on repeated `FlushExtent` scans.
    if !is_canonical
        && store
            .streams
            .pin()
            .get(&req.stream_id)
            .is_some_and(|s| s.is_partial_flushed_at(req.extent_id, actual_end_offset))
    {
        info!(
            "flush: skipping already-uploaded partial DR extent {} for stream {} (actual_end={}, requested_end={})",
            req.extent_id, req.stream_id, actual_end_offset, req.end_offset,
        );
        return true;
    }

    let compression = uploader.compression();
    let encode_span = Span::enter_with_local_parent("s3.encode_extent");
    let encoded: Bytes =
        match tokio::task::spawn_blocking(move || Bytes::from(snapshot.encode(compression)))
            .in_span(encode_span)
            .await
        {
            Ok(bytes) => bytes,
            Err(e) => {
                warn!(
                    "flush: encode task failed for stream {} extent {}: {}",
                    req.stream_id, req.extent_id, e,
                );
                return false;
            }
        };

    // S3 key uses actual_end_offset: canonical if full data, distinct if partial.
    let key = s3_key(
        uploader.namespace(),
        req.stream_id,
        req.start_offset,
        actual_end_offset,
    );
    let data_len = encoded.len();

    // Upload with retry. In steady state retries indefinitely (S3 is the durability
    // layer); once graceful shutdown starts, retries are bounded by `deadline_rx`.
    let mut attempt = 0u32;
    let mut delay = INITIAL_RETRY_DELAY;
    loop {
        let current_deadline = *deadline_rx.borrow();
        if let Some(deadline) = current_deadline
            && Instant::now() >= deadline
        {
            warn!(
                "S3 flusher shutdown grace timeout expired before flushing stream {} extent {}",
                req.stream_id, req.extent_id,
            );
            if let Some(s) = store.streams.pin().get(&req.stream_id) {
                s.finish_flush(req.extent_id);
            }
            return false;
        }

        attempt += 1;
        let attempt_timeout = uploader.attempt_timeout().max(Duration::from_millis(1));

        // On retries, partial DR uploads (`CARBON-016`), or SM-directed DR /
        // `Panic` peer offloads (`check_exists_before_put` — P2-3), check if
        // another replica already uploaded this object (bounded by both
        // per-attempt timeout and graceful shutdown deadline — `CARBON-008`).
        if attempt > 1 || !is_canonical || req.check_exists_before_put {
            let exists_attempt_deadline = Instant::now() + attempt_timeout;
            let effective_exists_deadline = match current_deadline {
                Some(sd) => sd.min(exists_attempt_deadline),
                None => exists_attempt_deadline,
            };
            let exists_res = match tokio::time::timeout_at(
                effective_exists_deadline,
                uploader.exists(&key),
            )
            .await
            {
                Ok(v) => v,
                Err(_) => {
                    if current_deadline.is_some_and(|sd| Instant::now() >= sd) {
                        warn!(
                            "S3 flusher shutdown grace timeout expired during HEAD check for stream {} extent {}",
                            req.stream_id, req.extent_id,
                        );
                        if let Some(s) = store.streams.pin().get(&req.stream_id) {
                            s.finish_flush(req.extent_id);
                        }
                        return false;
                    }
                    warn!(
                        "S3 HEAD dedup check timed out ({attempt_timeout:?}) for stream {} extent {}; proceeding to upload attempt",
                        req.stream_id, req.extent_id,
                    );
                    false
                }
            };
            if exists_res {
                info!(
                    "flush: extent {} for stream {} already exists at s3://{}/{}, skipping upload",
                    req.extent_id,
                    req.stream_id,
                    uploader.bucket(),
                    key,
                );
                break;
            }
        }

        let upload_span = Span::enter_with_local_parent("s3.upload")
            .with_property(|| ("s3.bucket", uploader.bucket().to_string()))
            .with_property(|| ("s3.key", key.clone()))
            .with_property(|| ("s3.bytes", data_len.to_string()))
            .with_property(|| ("s3.attempt", attempt.to_string()))
            .with_property(|| ("span.kind", "client"));

        // Bound every upload attempt by `attempt_timeout` in steady state so stalled
        // HTTP sockets can never wedge `s3_flush_concurrency` permits permanently (`CARBON-008`).
        let upload_result = {
            let upload_fut = uploader.upload(&key, encoded.clone()).in_span(upload_span);
            tokio::pin!(upload_fut);

            let attempt_deadline = Instant::now() + attempt_timeout;
            let maybe_deadline = *deadline_rx.borrow();
            if let Some(shutdown_deadline) = maybe_deadline {
                let effective = shutdown_deadline.min(attempt_deadline);
                match tokio::time::timeout_at(effective, &mut upload_fut).await {
                    Ok(res) => Some(res),
                    Err(_) if Instant::now() >= shutdown_deadline => None,
                    Err(_) => Some(Err(format!(
                        "S3 upload attempt timed out after {attempt_timeout:?}"
                    ))),
                }
            } else {
                tokio::select! {
                    res = &mut upload_fut => Some(res),
                    _ = tokio::time::sleep_until(attempt_deadline) => {
                        Some(Err(format!(
                            "S3 upload attempt timed out after {attempt_timeout:?}"
                        )))
                    }
                    changed = deadline_rx.changed() => {
                        let new_deadline = if changed.is_ok() { *deadline_rx.borrow() } else { None };
                        if let Some(shutdown_deadline) = new_deadline {
                            let effective = shutdown_deadline.min(attempt_deadline);
                            match tokio::time::timeout_at(effective, &mut upload_fut).await {
                                Ok(res) => Some(res),
                                Err(_) if Instant::now() >= shutdown_deadline => None,
                                Err(_) => Some(Err(format!(
                                    "S3 upload attempt timed out after {attempt_timeout:?}"
                                ))),
                            }
                        } else {
                            match tokio::time::timeout_at(attempt_deadline, &mut upload_fut).await {
                                Ok(res) => Some(res),
                                Err(_) => Some(Err(format!(
                                    "S3 upload attempt timed out after {attempt_timeout:?}"
                                ))),
                            }
                        }
                    }
                }
            }
        };

        match upload_result {
            None => {
                warn!(
                    "S3 flusher shutdown grace timeout expired mid-upload for stream {} extent {}",
                    req.stream_id, req.extent_id,
                );
                if let Some(s) = store.streams.pin().get(&req.stream_id) {
                    s.finish_flush(req.extent_id);
                }
                return false;
            }
            Some(Ok(())) => {
                store
                    .metrics
                    .s3_flushes_ok_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                store
                    .metrics
                    .s3_flushed_bytes_total
                    .fetch_add(data_len as u64, std::sync::atomic::Ordering::Relaxed);
                if attempt > 1 {
                    info!(
                        "flushed extent {} for stream {} to s3://{}/{} ({} bytes, after {} attempts)",
                        req.extent_id,
                        req.stream_id,
                        uploader.bucket(),
                        key,
                        data_len,
                        attempt,
                    );
                } else {
                    info!(
                        "flushed extent {} for stream {} to s3://{}/{} ({} bytes)",
                        req.extent_id,
                        req.stream_id,
                        uploader.bucket(),
                        key,
                        data_len,
                    );
                }
                break;
            }
            Some(Err(e)) => {
                store
                    .metrics
                    .s3_flushes_err_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                warn!(
                    "flush attempt {} failed for stream {} extent {}: {}, retrying in {:?}",
                    attempt, req.stream_id, req.extent_id, e, delay,
                );
                let backoff_deadline = *deadline_rx.borrow();
                if let Some(deadline) = backoff_deadline {
                    if tokio::time::timeout_at(deadline, sleep(delay))
                        .await
                        .is_err()
                    {
                        warn!(
                            "S3 flusher shutdown grace timeout expired while backing off for stream {} extent {}",
                            req.stream_id, req.extent_id,
                        );
                        if let Some(s) = store.streams.pin().get(&req.stream_id) {
                            s.finish_flush(req.extent_id);
                        }
                        return false;
                    }
                } else {
                    tokio::select! {
                        _ = sleep(delay) => {}
                        changed = deadline_rx.changed() => {
                            let new_deadline = if changed.is_ok() { *deadline_rx.borrow() } else { None };
                            if let Some(deadline) = new_deadline
                                && Instant::now() >= deadline
                            {
                                if let Some(s) = store.streams.pin().get(&req.stream_id) {
                                    s.finish_flush(req.extent_id);
                                }
                                return false;
                            }
                        }
                    }
                }
                delay = (delay * 2).min(MAX_RETRY_DELAY);
            }
        }
    }

    // Release large encoded buffers off the async runtime so freeing 256 MiB
    // cannot stall Tokio worker threads.
    if data_len >= 1024 * 1024 {
        tokio::task::spawn_blocking(move || drop(encoded));
    } else {
        drop(encoded);
    }

    if is_canonical {
        // Read the extent's own epoch — the immutable epoch assigned at extent
        // creation time. This is distinct from the stream's current epoch which
        // may have been bumped by RegisterExtent for a successor extent.
        let epoch = store
            .streams
            .pin()
            .get(&req.stream_id)
            .and_then(|s| s.with_extent(req.extent_id, |ext| ext.epoch))
            .unwrap_or(req.epoch);

        if let Some(ref tx) = store.update_tx {
            let _ = tx
                .send(ExtentUpdate::Flushed {
                    stream_id: req.stream_id,
                    extent_id: req.extent_id,
                    epoch,
                    start_offset: req.start_offset,
                    end_offset: req.end_offset,
                    s3_key: key.clone(),
                    first_timestamp_ms,
                    max_timestamp_ms,
                })
                .await;
        }

        if let Some(stream) = store.streams.pin().get(&req.stream_id) {
            stream.clear_partial_flushed(req.extent_id);
            let _ = stream.mark_extent_flushed(req.extent_id, None);
        }
    } else {
        if let Some(stream) = store.streams.pin().get(&req.stream_id) {
            stream.mark_partial_flushed(req.extent_id, actual_end_offset);
        }
        info!(
            "flush: partial upload for stream {} extent {} (actual_end={}, requested_end={}), \
             not marking as flushed — waiting for canonical upload",
            req.stream_id, req.extent_id, actual_end_offset, req.end_offset,
        );
    }

    // Clear DR flush dedup tracker (no-op if this was a Primary flush).
    if let Some(s) = store.streams.pin().get(&req.stream_id) {
        s.finish_flush(req.extent_id);
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use common::types::{Epoch, Offset, StorageClass};
    use parking_lot::Mutex;

    struct MockUploader {
        uploaded_keys: Mutex<Vec<String>>,
        delay: Duration,
        fail_always: bool,
    }

    impl S3Uploader for MockUploader {
        fn bucket(&self) -> &str {
            "mock-bucket"
        }

        fn namespace(&self) -> &str {
            "mock-ns"
        }

        fn compression(&self) -> Compression {
            Compression::None
        }

        async fn exists(&self, _key: &str) -> bool {
            false
        }

        async fn upload(&self, key: &str, _data: Bytes) -> Result<(), String> {
            if !self.delay.is_zero() {
                sleep(self.delay).await;
            }
            if self.fail_always {
                return Err("mock s3 unavailable".to_string());
            }
            self.uploaded_keys.lock().push(key.to_string());
            Ok(())
        }
    }

    fn setup_store_with_sealed_extent(
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> (Arc<ExtentNodeStore>, mpsc::Receiver<ExtentUpdate>) {
        let mut store = ExtentNodeStore::new();
        let (update_tx, update_rx) = mpsc::channel(16);
        store.set_update_tx(update_tx);
        let store = Arc::new(store);

        let stream = crate::stream::Stream::new(stream_id);
        stream.set_storage_class(StorageClass::S3);
        stream.register_extent_simple(extent_id, Offset(0), 1024, Epoch(0));
        stream
            .append(extent_id, Bytes::from_static(b"hello"))
            .unwrap();
        stream.seal(extent_id, Some(1));
        store.streams.pin().insert(stream_id, stream);

        (store, update_rx)
    }

    #[tokio::test]
    async fn shutdown_drains_in_flight_and_queued_flushes() {
        let (store, mut update_rx) = setup_store_with_sealed_extent(StreamId(1), ExtentId(1));
        // Add a second sealed extent on the same stream.
        {
            let guard = store.streams.pin();
            let stream = guard.get(&StreamId(1)).unwrap();
            stream.register_extent_simple(ExtentId(2), Offset(1), 1024, Epoch(0));
            stream
                .append(ExtentId(2), Bytes::from_static(b"world"))
                .unwrap();
            stream.seal(ExtentId(2), Some(2));
        }

        let uploader = Arc::new(MockUploader {
            uploaded_keys: Mutex::new(Vec::new()),
            delay: Duration::from_millis(40),
            fail_always: false,
        });

        let (flush_tx, flush_rx) = mpsc::channel(16);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        // Enqueue both requests before signaling shutdown.
        flush_tx
            .send(FlushRequest {
                stream_id: StreamId(1),
                extent_id: ExtentId(1),
                start_offset: 0,
                end_offset: 1,
                epoch: Epoch(0),
                check_exists_before_put: false,
            })
            .await
            .unwrap();
        flush_tx
            .send(FlushRequest {
                stream_id: StreamId(1),
                extent_id: ExtentId(2),
                start_offset: 1,
                end_offset: 2,
                epoch: Epoch(0),
                check_exists_before_put: false,
            })
            .await
            .unwrap();

        let handle = tokio::spawn(run_with_uploader(
            Arc::clone(&uploader),
            Arc::clone(&store),
            flush_rx,
            shutdown_rx,
            Duration::from_secs(5),
            1,
        ));

        // Let the first upload start, then trigger graceful shutdown mid-upload.
        sleep(Duration::from_millis(10)).await;
        let _ = shutdown_tx.send(None);
        handle.await.unwrap();

        let keys = uploader.uploaded_keys.lock().clone();
        assert_eq!(
            keys,
            vec![
                "mock-ns/data/1/0_1.dat".to_string(),
                "mock-ns/data/1/1_2.dat".to_string()
            ]
        );

        // Both ExtentUpdate::Flushed notifications should have been emitted.
        let mut flushed_ids = Vec::new();
        while let Ok(ExtentUpdate::Flushed { extent_id, .. }) = update_rx.try_recv() {
            flushed_ids.push(extent_id);
        }
        assert_eq!(flushed_ids, vec![ExtentId(1), ExtentId(2)]);
    }

    #[tokio::test]
    async fn shutdown_respects_grace_timeout_when_s3_fails() {
        let (store, _update_rx) = setup_store_with_sealed_extent(StreamId(7), ExtentId(1));
        let uploader = Arc::new(MockUploader {
            uploaded_keys: Mutex::new(Vec::new()),
            delay: Duration::from_millis(20),
            fail_always: true,
        });

        let (flush_tx, flush_rx) = mpsc::channel(16);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        flush_tx
            .send(FlushRequest {
                stream_id: StreamId(7),
                extent_id: ExtentId(1),
                start_offset: 0,
                end_offset: 1,
                epoch: Epoch(0),
                check_exists_before_put: false,
            })
            .await
            .unwrap();

        let handle = tokio::spawn(run_with_uploader(
            Arc::clone(&uploader),
            Arc::clone(&store),
            flush_rx,
            shutdown_rx,
            Duration::from_millis(150),
            4,
        ));

        sleep(Duration::from_millis(10)).await;
        let start = Instant::now();
        let _ = shutdown_tx.send(None);
        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("flusher must exit within shutdown grace timeout")
            .unwrap();

        assert!(
            start.elapsed() < Duration::from_secs(1),
            "flusher should respect 150ms grace timeout, took {:?}",
            start.elapsed()
        );
        assert!(uploader.uploaded_keys.lock().is_empty());
    }

    #[tokio::test]
    async fn concurrent_flushes_run_in_parallel() {
        let mut store = ExtentNodeStore::new();
        let (update_tx, mut update_rx) = mpsc::channel(16);
        store.set_update_tx(update_tx);
        let store = Arc::new(store);

        let (flush_tx, flush_rx) = mpsc::channel(16);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();

        for s in 1..=4u32 {
            let stream = crate::stream::Stream::new(StreamId(s));
            stream.set_storage_class(StorageClass::S3);
            stream.register_extent_simple(ExtentId(1), Offset(0), 1024, Epoch(0));
            stream
                .append(ExtentId(1), Bytes::from_static(b"data"))
                .unwrap();
            stream.seal(ExtentId(1), Some(1));
            store.streams.pin().insert(StreamId(s), stream);
            flush_tx
                .send(FlushRequest {
                    stream_id: StreamId(s),
                    extent_id: ExtentId(1),
                    start_offset: 0,
                    end_offset: 1,
                    epoch: Epoch(0),
                    check_exists_before_put: false,
                })
                .await
                .unwrap();
        }

        let uploader = Arc::new(MockUploader {
            uploaded_keys: Mutex::new(Vec::new()),
            delay: Duration::from_millis(80),
            fail_always: false,
        });

        let start = Instant::now();
        let handle = tokio::spawn(run_with_uploader(
            Arc::clone(&uploader),
            Arc::clone(&store),
            flush_rx,
            shutdown_rx,
            Duration::from_secs(5),
            4,
        ));

        // Wait for all 4 flushed updates.
        for _ in 0..4 {
            tokio::time::timeout(Duration::from_secs(2), update_rx.recv())
                .await
                .expect("timed out waiting for concurrent flush")
                .expect("update channel closed");
        }
        let elapsed = start.elapsed();
        let _ = shutdown_tx.send(None);
        handle.await.unwrap();

        assert_eq!(uploader.uploaded_keys.lock().len(), 4);
        // Sequential would take >= 320ms; 4-way parallel completes in ~80-120ms.
        assert!(
            elapsed < Duration::from_millis(240),
            "4 concurrent 80ms flushes should overlap, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn carbon_008_hung_uploader_times_out_attempt_and_retries_to_success() {
        use std::sync::atomic::{AtomicU32, Ordering};

        struct HungThenOkUploader {
            calls: AtomicU32,
            uploaded_keys: Mutex<Vec<String>>,
            attempt_timeout: Duration,
        }

        impl S3Uploader for HungThenOkUploader {
            fn bucket(&self) -> &str {
                "mock-bucket"
            }
            fn namespace(&self) -> &str {
                "mock-ns"
            }
            fn compression(&self) -> Compression {
                Compression::None
            }
            fn attempt_timeout(&self) -> Duration {
                self.attempt_timeout
            }
            async fn exists(&self, _key: &str) -> bool {
                false
            }
            async fn upload(&self, key: &str, _data: Bytes) -> Result<(), String> {
                let n = self.calls.fetch_add(1, Ordering::AcqRel) + 1;
                if n == 1 {
                    // Simulate a blackholed S3 TCP connection that never responds.
                    sleep(Duration::from_secs(30)).await;
                }
                self.uploaded_keys.lock().push(key.to_string());
                Ok(())
            }
        }

        let (store, mut update_rx) = setup_store_with_sealed_extent(StreamId(88), ExtentId(1));
        let uploader = Arc::new(HungThenOkUploader {
            calls: AtomicU32::new(0),
            uploaded_keys: Mutex::new(Vec::new()),
            attempt_timeout: Duration::from_millis(80),
        });

        let (flush_tx, flush_rx) = mpsc::channel(4);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        flush_tx
            .send(FlushRequest {
                stream_id: StreamId(88),
                extent_id: ExtentId(1),
                start_offset: 0,
                end_offset: 1,
                epoch: Epoch(0),
                check_exists_before_put: false,
            })
            .await
            .unwrap();

        let handle = tokio::spawn(run_with_uploader(
            Arc::clone(&uploader),
            Arc::clone(&store),
            flush_rx,
            shutdown_rx,
            Duration::from_secs(5),
            1,
        ));

        let upd = tokio::time::timeout(Duration::from_secs(3), update_rx.recv())
            .await
            .expect("flusher must time out hung attempt 1 and succeed on retry")
            .expect("update channel open");
        assert!(matches!(
            upd,
            ExtentUpdate::Flushed {
                stream_id: StreamId(88),
                extent_id: ExtentId(1),
                ..
            }
        ));
        assert_eq!(uploader.calls.load(Ordering::Acquire), 2);
        assert_eq!(
            store.metrics.s3_flushes_err_total.load(Ordering::Relaxed),
            1
        );
        assert_eq!(store.metrics.s3_flushes_ok_total.load(Ordering::Relaxed), 1);

        let _ = shutdown_tx.send(None);
        handle.await.unwrap();
    }

    /// CARBON-016: Repeated `FlushRequest`s for a lagging partial replica
    /// (`actual_end_offset < req.end_offset`) must upload the partial S3 object
    /// at most once instead of re-encoding and re-PUTting on every SM scan.
    #[tokio::test]
    async fn carbon_016_partial_dr_upload_deduplicated_across_repeated_flush_requests() {
        let (store, mut update_rx) = setup_store_with_sealed_extent(StreamId(91), ExtentId(1));
        let uploader = Arc::new(MockUploader {
            uploaded_keys: Mutex::new(Vec::new()),
            delay: Duration::from_millis(5),
            fail_always: false,
        });

        let (flush_tx, flush_rx) = mpsc::channel(8);
        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let handle = tokio::spawn(run_with_uploader(
            Arc::clone(&uploader),
            Arc::clone(&store),
            flush_rx,
            shutdown_rx,
            Duration::from_secs(5),
            1,
        ));

        // Send 3 repeated FlushRequests requesting canonical end_offset = 5,
        // while this lagging replica only holds [0, 1).
        for _ in 0..3 {
            flush_tx
                .send(FlushRequest {
                    stream_id: StreamId(91),
                    extent_id: ExtentId(1),
                    start_offset: 0,
                    end_offset: 5,
                    epoch: Epoch(0),
                    check_exists_before_put: false,
                })
                .await
                .unwrap();
            sleep(Duration::from_millis(40)).await;
        }

        let _ = shutdown_tx.send(None);
        handle.await.unwrap();

        let keys = uploader.uploaded_keys.lock().clone();
        assert_eq!(
            keys.len(),
            1,
            "CARBON-016: partial DR extent must be uploaded once across repeated scans, got: {keys:?}"
        );
        assert!(keys[0].ends_with("0_1.dat"), "unexpected key: {}", keys[0]);
        assert!(
            update_rx.try_recv().is_err(),
            "partial upload must not notify SM as canonical Flushed"
        );
    }
}

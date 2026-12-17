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

    // Capture a lightweight zero-copy snapshot lock-free via `StreamView`,
    // then run the CPU/memory-heavy S3 encoding + CRC32 on Tokio's blocking
    // pool so async worker threads and rollovers are never stalled.
    let (stream_arc, mut snapshot, needs_live_ps) = {
        let guard = store.streams.pin();
        let stream = match guard.get(&req.stream_id) {
            Some(s) => std::sync::Arc::clone(s),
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
                if snapshot.offset_span > 0 {
                    if let Some(cached_ps) = stream
                        .cached_sealed_producer_state(req.extent_id, snapshot.actual_end_offset)
                    {
                        (stream, snapshot.with_producer_state(cached_ps), false)
                    } else if !stream.has_producers() {
                        (stream, snapshot, false)
                    } else {
                        (stream, snapshot, true)
                    }
                } else {
                    (stream, snapshot, false)
                }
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
    if needs_live_ps {
        let end_off = snapshot.actual_end_offset;
        let now_ms = crate::producer_state::unix_now_ms();
        let exp_ms = store.producer_id_expiration_ms();
        let ps = store
            .submit_stream_op_inline(
                &stream_arc,
                |state| {
                    stream_arc.encode_producer_state_snapshot_with_state(
                        state,
                        Some(end_off),
                        now_ms,
                        exp_ms,
                    )
                },
                |reply| crate::store::StreamOps::CaptureProducerSnapshot {
                    max_end_offset: Some(end_off),
                    now_ms,
                    expiration_ms: exp_ms,
                    reply,
                },
            )
            .await
            .flatten();
        snapshot = snapshot.with_producer_state(ps);
    }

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
                store.record_s3_flush_ok();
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
                store.record_s3_flush_err();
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

        let stream_for_mark = store.streams.pin().get(&req.stream_id).cloned();
        if let Some(stream) = stream_for_mark {
            stream.clear_partial_flushed(req.extent_id);
            let eid = req.extent_id;
            let _ = store
                .submit_stream_op_inline(
                    &stream,
                    |state| stream.mark_extent_flushed_with_state(state, eid, None),
                    |reply| crate::store::StreamOps::MarkExtentFlushed {
                        extent_id: eid,
                        expected_epoch: None,
                        reply,
                    },
                )
                .await;
        }
        // Release local ring-buffer pin once S3 durability + SM metadata update succeeded.
        store.unpin_journal_extent(req.stream_id, req.extent_id);
        // Evicting a flushed extent frees shared node-wide ArenaBudget; wake
        // this stream and any peer streams waiting in `deferred_successor`.
        store
            .try_resume_deferred_successors_after_flush(req.stream_id)
            .await;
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
mod tests;

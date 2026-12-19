use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use common::errors::{InternalSnafu, StorageError};
use common::hasher::IdentityBuildHasher;
use common::types::{Epoch, ErrorCode, ExtentId, ExtentProgressEntry, Offset, StreamId};
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::{mpsc, oneshot};

use super::{StreamManagerClient, StreamManagerSession};
use crate::store::{ExtentNodeStore, ExtentUpdate};

impl StreamManagerClient {
    // ── Ordered extent lifecycle task (shares single StreamManagerSession) ─────────

    /// Drains durable extent lifecycle notifications (`UpdateExtentImmutable`
    /// and `UpdateExtentFlushed`) in strict FIFO order over the shared
    /// multiplexed [`StreamManagerSession`], preserving a bounded retry buffer across
    /// reconnects and honoring shutdown barriers (`flush_pending_updates`).
    pub(super) async fn update_loop(
        store: Arc<ExtentNodeStore>,
        session: Arc<StreamManagerSession>,
        mut shutdown_rx: oneshot::Receiver<()>,
        rpc_request_timeout: Duration,
        mut update_rx: mpsc::Receiver<ExtentUpdate>,
        mut barrier_rx: mpsc::Receiver<oneshot::Sender<()>>,
    ) {
        const MAX_PENDING_RETRY: usize = 4096;
        const INITIAL_RETRY_BACKOFF: Duration = Duration::from_millis(100);
        const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(2);

        if !session.has_addrs() {
            let _ = shutdown_rx.await;
            return;
        }

        let mut pending_retry: VecDeque<ExtentUpdate> = VecDeque::new();
        let mut pending_barrier: Option<oneshot::Sender<()>> = None;
        let mut backoff = INITIAL_RETRY_BACKOFF;

        loop {
            // Replay any failed durable notifications first.
            if !pending_retry.is_empty() || pending_barrier.is_some() {
                let mut retry_failed = false;
                while let Some(update) = pending_retry.pop_front() {
                    if let Err(e) =
                        Self::send_extent_update(&store, &session, &update, rpc_request_timeout)
                            .await
                    {
                        warn!("retrying extent update after error: {e}");
                        pending_retry.push_front(update);
                        retry_failed = true;
                        break;
                    }
                    backoff = INITIAL_RETRY_BACKOFF;
                }
                if !retry_failed && let Some(reply_tx) = pending_barrier.take() {
                    while let Ok(update) = update_rx.try_recv() {
                        if matches!(update, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        if let Err(e) =
                            Self::send_extent_update(&store, &session, &update, rpc_request_timeout)
                                .await
                        {
                            warn!("extent update failed while draining barrier: {e}");
                            if pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(update);
                            }
                            retry_failed = true;
                            break;
                        }
                        backoff = INITIAL_RETRY_BACKOFF;
                    }
                    if retry_failed {
                        pending_barrier = Some(reply_tx);
                    } else {
                        let _ = reply_tx.send(());
                    }
                }
                if retry_failed {
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = &mut shutdown_rx => {
                            Self::drain_updates_on_shutdown(
                                &store,
                                &session,
                                &mut pending_retry,
                                &mut update_rx,
                                rpc_request_timeout,
                            )
                            .await;
                            return;
                        }
                    }
                    backoff = (backoff * 2).min(MAX_RETRY_BACKOFF);
                    continue;
                }
            }

            tokio::select! {
                Some(update) = update_rx.recv() => {
                    if matches!(update, ExtentUpdate::Progress { .. }) {
                        continue;
                    }
                    if let Err(e) =
                        Self::send_extent_update(&store, &session, &update, rpc_request_timeout).await
                    {
                        warn!("extent update failed (will retry): {e}");
                        if pending_retry.len() < MAX_PENDING_RETRY {
                            pending_retry.push_back(update);
                        }
                        continue;
                    }
                    backoff = INITIAL_RETRY_BACKOFF;
                    while let Ok(next) = update_rx.try_recv() {
                        if matches!(next, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        if let Err(e) =
                            Self::send_extent_update(&store, &session, &next, rpc_request_timeout).await
                        {
                            warn!("queued extent update failed (will retry): {e}");
                            if pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(next);
                            }
                            break;
                        }
                    }
                }
                Some(reply_tx) = barrier_rx.recv() => {
                    let mut failed = false;
                    while let Ok(update) = update_rx.try_recv() {
                        if matches!(update, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        if let Err(e) =
                            Self::send_extent_update(&store, &session, &update, rpc_request_timeout).await
                        {
                            warn!("extent update failed during barrier: {e}");
                            if pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(update);
                            }
                            failed = true;
                            break;
                        }
                    }
                    if failed {
                        pending_barrier = Some(reply_tx);
                    } else {
                        let _ = reply_tx.send(());
                    }
                }
                _ = &mut shutdown_rx => {
                    info!("update loop received shutdown signal; draining pending extent updates");
                    Self::drain_updates_on_shutdown(
                        &store,
                        &session,
                        &mut pending_retry,
                        &mut update_rx,
                        rpc_request_timeout,
                    )
                    .await;
                    return;
                }
            }
        }
    }

    async fn drain_updates_on_shutdown(
        store: &Arc<ExtentNodeStore>,
        session: &Arc<StreamManagerSession>,
        pending_retry: &mut VecDeque<ExtentUpdate>,
        update_rx: &mut mpsc::Receiver<ExtentUpdate>,
        rpc_request_timeout: Duration,
    ) {
        let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while let Ok(u) = update_rx.try_recv() {
            if !matches!(u, ExtentUpdate::Progress { .. }) {
                pending_retry.push_back(u);
            }
        }
        while let Some(update) = pending_retry.pop_front() {
            let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!("timed out draining pending extent updates on shutdown");
                break;
            }
            if let Err(e) = Self::send_extent_update(
                store,
                session,
                &update,
                remaining.min(rpc_request_timeout),
            )
            .await
            {
                warn!("failed to deliver pending extent update during shutdown: {e}");
                break;
            }
        }
    }

    // ── Delta-batched progress task (shares single StreamManagerSession) ───────────

    /// Periodically reports **only changed** Primary quorum-committed offsets
    /// in batched `UpdateExtentProgressBatch` frames over the shared
    /// multiplexed [`StreamManagerSession`].
    pub(super) async fn progress_loop(
        store: Arc<ExtentNodeStore>,
        session: Arc<StreamManagerSession>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        rpc_request_timeout: Duration,
    ) {
        const PROGRESS_RPC_BATCH_SIZE: usize = 512;

        if !session.has_addrs() {
            let _ = shutdown_rx.await;
            return;
        }

        let interval_duration = Duration::from_millis((heartbeat_interval_ms as u64).max(1));
        let mut ticker = tokio::time::interval(interval_duration);
        ticker.tick().await; // consume first immediate tick

        let mut last_reported: HashMap<StreamId, (Epoch, ExtentId, u64), IdentityBuildHasher> =
            HashMap::with_hasher(IdentityBuildHasher);

        loop {
            tokio::select! {
                _ = &mut shutdown_rx => return,
                _ = ticker.tick() => {}
            }
            if session.is_shutting_down() {
                return;
            }

            let snapshot = store.snapshot_active_extents();
            if last_reported.len() > snapshot.len().saturating_mul(2).max(64) {
                last_reported.retain(|sid, _| store.streams.pin().contains_key(sid));
            }

            let mut changed: Vec<ExtentProgressEntry> = Vec::new();
            for (stream_id, extent_id, current_offset, epoch) in snapshot {
                if last_reported.get(&stream_id) == Some(&(epoch, extent_id, current_offset)) {
                    continue;
                }
                changed.push(ExtentProgressEntry {
                    stream_id,
                    epoch,
                    extent_id,
                    current_offset: Offset(current_offset),
                });
            }

            if changed.is_empty() {
                continue;
            }

            for chunk in changed.chunks(PROGRESS_RPC_BATCH_SIZE) {
                if session.is_shutting_down() {
                    return;
                }
                let req_id = session.alloc_request_id();
                let frame = Frame::new(
                    VariableHeader::UpdateExtentProgressBatch {
                        request_id: req_id,
                        entries: chunk.to_vec(),
                    },
                    None,
                );

                match session
                    .send_request_with_timeout(frame, rpc_request_timeout, false)
                    .await
                {
                    Ok((_, resp, _))
                        if matches!(
                            resp.variable_header,
                            VariableHeader::UpdateExtentAck { request_id, .. } if request_id == req_id
                        ) =>
                    {
                        for entry in chunk {
                            last_reported.insert(
                                entry.stream_id,
                                (entry.epoch, entry.extent_id, entry.current_offset.0),
                            );
                        }
                    }
                    Ok((client, resp, _)) => {
                        warn!(
                            "StreamManager rejected UpdateExtentProgressBatch: {:?}",
                            resp.error_message()
                        );
                        if matches!(
                            resp.variable_header,
                            VariableHeader::UpdateExtentError {
                                error_code: ErrorCode::InternalError,
                                ..
                            }
                        ) {
                            session.invalidate(&client).await;
                        }
                        break;
                    }
                    Err(e) => {
                        warn!("UpdateExtentProgressBatch failed: {e}");
                        break;
                    }
                }
            }
        }
    }

    /// Send a single `UPDATE_EXTENT` lifecycle frame on the shared multiplexed
    /// session and await `UpdateExtentAck` / `UpdateExtentError`.
    pub(super) async fn send_extent_update(
        store: &Arc<ExtentNodeStore>,
        session: &Arc<StreamManagerSession>,
        update: &ExtentUpdate,
        rpc_request_timeout: Duration,
    ) -> Result<(), StorageError> {
        let req_id = session.alloc_request_id();
        common::fault_point!(
            asynchronous "rollover.notify",
            return Err(InternalSnafu { message: "injected notification failure" }.build()),
            if matches!(update, ExtentUpdate::Sealed { .. })
        );
        // Includes retry, reconciliation and deferred successor notifications.
        if let ExtentUpdate::Sealed {
            stream_id,
            epoch,
            new_extent_id,
            ..
        } = update
            && new_extent_id.0 != 0
            && store.journal().is_some()
            && store
                .streams
                .pin()
                .get(stream_id)
                .is_some_and(|s| s.storage_class().uses_journal())
            && !store.wait_init(*stream_id, *epoch, *new_extent_id).await
        {
            return Err(InternalSnafu {
                message: "successor initialization was not durable",
            }
            .build());
        }
        let (frame, desc) = match update {
            ExtentUpdate::Sealed {
                stream_id,
                sealed_extent_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                new_extent_id,
                new_extent_capacity,
                epoch,
                producer_state,
            } => (
                Frame::new(
                    VariableHeader::UpdateExtentImmutable {
                        request_id: req_id,
                        stream_id: *stream_id,
                        epoch: *epoch,
                        sealed_extent_id: *sealed_extent_id,
                        start_offset: Offset(*start_offset),
                        end_offset: Offset(*end_offset),
                        new_extent_id: *new_extent_id,
                        new_extent_capacity: *new_extent_capacity,
                        first_timestamp_ms: *first_timestamp_ms,
                        max_timestamp_ms: *max_timestamp_ms,
                        producer_state: producer_state.clone(),
                    },
                    None,
                ),
                format!("UpdateExtentImmutable stream={stream_id} extent={sealed_extent_id}"),
            ),
            ExtentUpdate::Flushed {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
                s3_key,
                first_timestamp_ms,
                max_timestamp_ms,
            } => (
                Frame::new(
                    VariableHeader::UpdateExtentFlushed {
                        request_id: req_id,
                        stream_id: *stream_id,
                        epoch: *epoch,
                        extent_id: *extent_id,
                        start_offset: Offset(*start_offset),
                        end_offset: Offset(*end_offset),
                        s3_key: (!s3_key.is_empty()).then(|| s3_key.clone()),
                        first_timestamp_ms: *first_timestamp_ms,
                        max_timestamp_ms: *max_timestamp_ms,
                    },
                    None,
                ),
                format!("UpdateExtentFlushed stream={stream_id} extent={extent_id}"),
            ),
            ExtentUpdate::Progress { .. } => return Ok(()),
        };

        let (client, resp, _) = session
            .send_request_with_timeout(frame, rpc_request_timeout, true)
            .await?;

        match resp.variable_header {
            VariableHeader::UpdateExtentAck {
                request_id,
                epoch_active,
                ..
            } if request_id == req_id => {
                match update {
                    ExtentUpdate::Sealed {
                        stream_id,
                        sealed_extent_id,
                        start_offset,
                        end_offset,
                        epoch,
                        ..
                    } => {
                        store.mark_extent_sm_seal_acked(*stream_id, *sealed_extent_id);
                        if epoch_active && start_offset == end_offset {
                            store
                                .confirm_extent_flushed(*stream_id, *sealed_extent_id)
                                .await;
                        } else if epoch_active {
                            store.enqueue_acked_flush(
                                *stream_id,
                                *sealed_extent_id,
                                *start_offset,
                                *end_offset,
                                *epoch,
                            );
                        }
                    }
                    ExtentUpdate::Flushed {
                        stream_id,
                        extent_id,
                        ..
                    } => {
                        // Metadata commit confirmed by StreamManager: now safe to mark
                        // the local extent Flushed (evictable) and release journal pin.
                        store.confirm_extent_flushed(*stream_id, *extent_id).await;
                    }
                    ExtentUpdate::Progress { .. } => {}
                }
                Ok(())
            }
            VariableHeader::UpdateExtentError {
                request_id,
                error_code,
                ..
            } if request_id == req_id => {
                let msg = resp.error_message().to_string();
                if matches!(error_code, ErrorCode::UnknownStream | ErrorCode::EpochStale) {
                    warn!("SM rejected {desc} permanently ({error_code:?}): {msg}");
                    if error_code == ErrorCode::UnknownStream
                        && let ExtentUpdate::Flushed {
                            stream_id,
                            extent_id,
                            ..
                        } = update
                    {
                        store.confirm_extent_flushed(*stream_id, *extent_id).await;
                    }
                    Ok(())
                } else {
                    warn!("SM returned retryable error for {desc} ({error_code:?}): {msg}");
                    session.invalidate(&client).await;
                    Err(InternalSnafu {
                        message: format!("SM error for {desc}: {msg}"),
                    }
                    .build())
                }
            }
            other => {
                warn!("unexpected response for {desc}: {:?}", other.opcode());
                session.invalidate(&client).await;
                Err(InternalSnafu {
                    message: format!("unexpected response for {desc}: {:?}", other.opcode()),
                }
                .build())
            }
        }
    }
}

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::errors::{InternalSnafu, StorageError};
use common::hasher::IdentityBuildHasher;
use common::types::{Epoch, ErrorCode, ExtentId, ExtentProgressEntry, Offset, Opcode, StreamId};
use futures_util::{SinkExt, StreamExt};
use log::{error, info, warn};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::Framed;

use super::{NodeRegistration, StreamManagerClient};
use crate::store::{ExtentNodeStore, ExtentUpdate};

impl StreamManagerClient {
    // ── Update connection ───────────────────────────────────────────────

    /// Reconnection loop for the extent update connection.
    ///
    /// Maintains a bounded retry buffer (`pending_retry`) across reconnects so
    /// critical `Flushed` and `Sealed` notifications are never silently dropped
    /// when a socket write fails or SM fails over (Finding 14).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn update_loop(
        store: Arc<ExtentNodeStore>,
        registration: NodeRegistration,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        shutting_down: Arc<AtomicBool>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
        mut update_rx: mpsc::Receiver<ExtentUpdate>,
        mut barrier_rx: mpsc::Receiver<oneshot::Sender<()>>,
    ) {
        if stream_manager_addrs.is_empty() {
            let _ = shutdown_rx.await;
            return;
        }
        const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_millis(100);
        const MAX_RECONNECT_BACKOFF: Duration = Duration::from_secs(2);
        let mut addr_index: usize = 0;
        let mut backoff = INITIAL_RECONNECT_BACKOFF;
        let mut pending_retry: std::collections::VecDeque<ExtentUpdate> =
            std::collections::VecDeque::new();
        let mut pending_barrier: Option<oneshot::Sender<()>> = None;
        let mut next_request_id: u32 = 1;
        loop {
            let addr = &stream_manager_addrs[addr_index % stream_manager_addrs.len()];
            let mut session_connected = false;
            match Self::update_session(
                &store,
                &registration,
                addr,
                heartbeat_interval_ms,
                &mut shutdown_rx,
                &shutting_down,
                rpc_connect_timeout,
                rpc_request_timeout,
                &mut update_rx,
                &mut barrier_rx,
                &mut pending_retry,
                &mut pending_barrier,
                &mut next_request_id,
                &mut session_connected,
            )
            .await
            {
                Ok(()) => {
                    // Shutdown signal received.
                    return;
                }
                Err(e) => {
                    warn!("StreamManager update connection to {addr} failed: {e}");
                }
            }
            if session_connected {
                backoff = INITIAL_RECONNECT_BACKOFF;
            }
            addr_index += 1;
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = &mut shutdown_rx => {
                    info!("update loop received shutdown signal during reconnect wait");
                    return;
                }
            }
            if !session_connected {
                backoff = (backoff * 2).min(MAX_RECONNECT_BACKOFF);
            }
        }
    }

    /// Single update session: Connect, replay any pending retries, drain extent updates
    /// awaiting real `UpdateExtentAck` responses, and send periodic progress updates.
    /// Returns `Err` on RPC/transport failure so `update_loop` reconnects / fails over
    /// and retries queued durable notifications.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn update_session(
        store: &Arc<ExtentNodeStore>,
        registration: &NodeRegistration,
        stream_manager_addr: &str,
        heartbeat_interval_ms: u32,
        shutdown_rx: &mut oneshot::Receiver<()>,
        shutting_down: &AtomicBool,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
        update_rx: &mut mpsc::Receiver<ExtentUpdate>,
        barrier_rx: &mut mpsc::Receiver<oneshot::Sender<()>>,
        pending_retry: &mut std::collections::VecDeque<ExtentUpdate>,
        pending_barrier: &mut Option<oneshot::Sender<()>>,
        next_request_id: &mut u32,
        session_connected: &mut bool,
    ) -> Result<(), StorageError> {
        const MAX_PENDING_RETRY: usize = 4096;

        let mut framed = if shutting_down.load(Ordering::Acquire) {
            // Node already sent Disconnect (`CARBON-004`): open a plain RPC socket
            // without sending `Connect` so SM never flips `node.state` back to Alive.
            Self::connect_framed_only(stream_manager_addr, rpc_connect_timeout).await?
        } else {
            Self::connect_and_handshake(
                registration,
                stream_manager_addr,
                heartbeat_interval_ms,
                rpc_connect_timeout,
                rpc_request_timeout,
            )
            .await?
        };
        *session_connected = true;
        info!("update connection established to StreamManager at {stream_manager_addr}");

        // Replay any critical updates that failed on the previous connection.
        while let Some(update) = pending_retry.pop_front() {
            if let Err(e) = Self::send_extent_update(
                store,
                &mut framed,
                next_request_id,
                &update,
                rpc_request_timeout,
            )
            .await
            {
                pending_retry.push_front(update);
                return Err(e);
            }
        }
        if let Some(reply_tx) = pending_barrier.take() {
            while let Ok(update) = update_rx.try_recv() {
                if matches!(update, ExtentUpdate::Progress { .. }) {
                    continue;
                }
                if let Err(e) = Self::send_extent_update(
                    store,
                    &mut framed,
                    next_request_id,
                    &update,
                    rpc_request_timeout,
                )
                .await
                {
                    if pending_retry.len() < MAX_PENDING_RETRY {
                        pending_retry.push_back(update);
                    }
                    *pending_barrier = Some(reply_tx);
                    return Err(e);
                }
            }
            let _ = reply_tx.send(());
        }

        loop {
            tokio::select! {
                Some(update) = update_rx.recv() => {
                    if let Err(e) = Self::send_extent_update(store, &mut framed, next_request_id, &update, rpc_request_timeout).await {
                        if !matches!(update, ExtentUpdate::Progress { .. }) && pending_retry.len() < MAX_PENDING_RETRY {
                            pending_retry.push_back(update);
                        }
                        return Err(e);
                    }
                    // Drain any additional queued updates to batch them.
                    while let Ok(update) = update_rx.try_recv() {
                        if let Err(e) = Self::send_extent_update(store, &mut framed, next_request_id, &update, rpc_request_timeout).await {
                            if !matches!(update, ExtentUpdate::Progress { .. }) && pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(update);
                            }
                            return Err(e);
                        }
                    }
                }
                Some(reply_tx) = barrier_rx.recv() => {
                    while let Ok(update) = update_rx.try_recv() {
                        if matches!(update, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        if let Err(e) = Self::send_extent_update(store, &mut framed, next_request_id, &update, rpc_request_timeout).await {
                            if pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(update);
                            }
                            *pending_barrier = Some(reply_tx);
                            return Err(e);
                        }
                    }
                    let _ = reply_tx.send(());
                }
                incoming = framed.next() => {
                    match incoming {
                        None => {
                            return InternalSnafu {
                                message: "StreamManager update connection closed while idle".to_string(),
                            }
                            .fail();
                        }
                        Some(Err(e)) => {
                            return InternalSnafu {
                                message: format!("StreamManager update connection error while idle: {e}"),
                            }
                            .fail();
                        }
                        Some(Ok(frame)) => {
                            warn!(
                                "unexpected unsolicited frame on SM update connection: {:?}",
                                frame.opcode()
                            );
                        }
                    }
                }
                _ = &mut *shutdown_rx => {
                    info!("update connection received shutdown signal; draining pending extent updates");
                    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                    while let Ok(update) = update_rx.try_recv() {
                        if matches!(update, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        let remaining =
                            drain_deadline.saturating_duration_since(tokio::time::Instant::now());
                        if remaining.is_zero() {
                            warn!("timed out draining pending extent updates on shutdown");
                            break;
                        }
                        if let Err(e) = Self::send_extent_update(
                            store,
                            &mut framed,
                            next_request_id,
                            &update,
                            remaining.min(rpc_request_timeout),
                        )
                        .await
                        {
                            warn!("failed to deliver pending extent update during shutdown: {e}");
                            break;
                        }
                    }
                    return Ok(());
                }
            }
        }
    }

    // ── Progress connection (delta-batched, isolated from lifecycle RPCs) ─

    /// Dedicated background task that periodically reports **only changed**
    /// Primary quorum-committed offsets in batched `UpdateExtentProgressBatch`
    /// frames (`CARBON-006`).
    ///
    /// Lazily opens its own SM connection only when at least one stream's
    /// offset has advanced, so idle/Secondary nodes open zero extra sockets
    /// and progress errors/stalls never affect `update_loop` or `heartbeat_loop`.
    pub(super) async fn progress_loop(
        store: Arc<ExtentNodeStore>,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        shutting_down: Arc<AtomicBool>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) {
        const PROGRESS_RPC_BATCH_SIZE: usize = 512;

        if stream_manager_addrs.is_empty() {
            let _ = shutdown_rx.await;
            return;
        }

        let interval_duration = Duration::from_millis((heartbeat_interval_ms as u64).max(1));
        let mut ticker = tokio::time::interval(interval_duration);
        ticker.tick().await; // consume first immediate tick

        let mut framed: Option<Framed<TcpStream, FrameCodec>> = None;
        let mut addr_index: usize = 0;
        let mut next_request_id: u32 = 1;
        let mut last_reported: HashMap<StreamId, (Epoch, ExtentId, u64), IdentityBuildHasher> =
            HashMap::with_hasher(IdentityBuildHasher);

        loop {
            tokio::select! {
                _ = &mut shutdown_rx => return,
                _ = ticker.tick() => {}
            }
            if shutting_down.load(Ordering::Acquire) {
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

            if framed.is_none() {
                let addr = &stream_manager_addrs[addr_index % stream_manager_addrs.len()];
                match Self::connect_framed_only(addr, rpc_connect_timeout).await {
                    Ok(conn) => framed = Some(conn),
                    Err(e) => {
                        warn!("progress connection to StreamManager {addr} failed: {e}");
                        addr_index = addr_index.wrapping_add(1);
                        continue;
                    }
                }
            }

            for chunk in changed.chunks(PROGRESS_RPC_BATCH_SIZE) {
                if shutting_down.load(Ordering::Acquire) {
                    return;
                }
                let req_id = next_request_id;
                next_request_id = next_request_id.wrapping_add(1);
                if next_request_id == 0 {
                    next_request_id = 1;
                }
                let frame = Frame::new(
                    VariableHeader::UpdateExtentProgressBatch {
                        request_id: req_id,
                        entries: chunk.to_vec(),
                    },
                    None,
                );

                let conn = framed.as_mut().expect("progress framed checked");
                let send_ok = tokio::time::timeout(rpc_request_timeout, conn.send(frame))
                    .await
                    .is_ok_and(|r| r.is_ok());
                if !send_ok {
                    warn!("failed/timed out sending UpdateExtentProgressBatch");
                    framed = None;
                    addr_index = addr_index.wrapping_add(1);
                    break;
                }

                match tokio::time::timeout(rpc_request_timeout, conn.next()).await {
                    Ok(Some(Ok(resp)))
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
                    Ok(Some(Ok(resp))) => {
                        warn!(
                            "StreamManager rejected UpdateExtentProgressBatch: {:?}",
                            resp.error_message()
                        );
                        framed = None;
                        addr_index = addr_index.wrapping_add(1);
                        break;
                    }
                    _ => {
                        warn!("failed/timed out reading UpdateExtentProgressBatch ACK");
                        framed = None;
                        addr_index = addr_index.wrapping_add(1);
                        break;
                    }
                }
            }
        }
    }

    // ── Shared helpers ──────────────────────────────────────────────────

    /// Open a TCP connection to StreamManager with `TCP_NODELAY` (no `Connect` frame).
    pub(super) async fn connect_framed_only(
        stream_manager_addr: &str,
        rpc_connect_timeout: Duration,
    ) -> Result<Framed<TcpStream, FrameCodec>, StorageError> {
        let stream =
            tokio::time::timeout(rpc_connect_timeout, TcpStream::connect(stream_manager_addr))
                .await
                .map_err(|_| {
                    InternalSnafu {
                        message: format!("connect timeout to {stream_manager_addr}"),
                    }
                    .build()
                })??;
        stream.set_nodelay(true).map_err(|e| {
            InternalSnafu {
                message: format!("set TCP_NODELAY: {e}"),
            }
            .build()
        })?;
        Ok(Framed::new(stream, FrameCodec))
    }

    /// TCP connect + Connect handshake. Shared by both connections.
    pub(super) async fn connect_and_handshake(
        registration: &NodeRegistration,
        stream_manager_addr: &str,
        heartbeat_interval_ms: u32,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) -> Result<Framed<TcpStream, FrameCodec>, StorageError> {
        let mut framed =
            Self::connect_framed_only(stream_manager_addr, rpc_connect_timeout).await?;

        // Send Connect with node identity and AZ / placement-group topology in FlatBuffers metadata.
        let connect_frame = Frame::new(
            VariableHeader::Connect {
                request_id: 0,
                node_id: registration.node_id.clone(),
                addr: registration.advertise_addr.clone(),
                heartbeat_interval_ms,
                availability_zone: registration.availability_zone.clone(),
                placement_group: registration.placement_group.clone(),
                incarnation_id: registration.incarnation_id,
            },
            None,
        );
        tokio::time::timeout(rpc_request_timeout, framed.send(connect_frame))
            .await
            .map_err(|_| {
                InternalSnafu {
                    message: "timeout sending Connect frame",
                }
                .build()
            })??;

        match tokio::time::timeout(rpc_request_timeout, framed.next()).await {
            Ok(Some(Ok(resp))) if resp.opcode() == Opcode::Connect => {
                info!("registered with StreamManager at {stream_manager_addr}");
            }
            Ok(Some(Ok(resp))) => {
                error!("unexpected Connect response: {:?}", resp.opcode());
                return Err(InternalSnafu {
                    message: "unexpected Connect response",
                }
                .build());
            }
            Ok(Some(Err(e))) => return Err(e),
            Ok(None) => {
                return Err(InternalSnafu {
                    message: "StreamManager connection closed after Connect",
                }
                .build());
            }
            Err(_) => {
                return Err(InternalSnafu {
                    message: "timeout waiting for ConnectAck from StreamManager",
                }
                .build());
            }
        }

        Ok(framed)
    }

    /// Send a single `UPDATE_EXTENT` request frame on an SM connection and await
    /// `UpdateExtentAck` / `UpdateExtentError`.
    ///
    /// Returns an error on timeout, transport failure, or retryable SM error so
    /// the caller reconnects / fails over and retries durable notifications.
    /// When `UpdateExtentImmutable` is acknowledged, marks `FLAG_SM_SEAL_ACKED` and
    /// enqueues the extent's S3 flush iff `epoch_active == true`.
    pub(super) async fn send_extent_update(
        store: &Arc<ExtentNodeStore>,
        framed: &mut Framed<TcpStream, FrameCodec>,
        next_request_id: &mut u32,
        update: &ExtentUpdate,
        rpc_request_timeout: Duration,
    ) -> Result<(), StorageError> {
        let req_id = *next_request_id;
        *next_request_id = next_request_id.wrapping_add(1);
        if *next_request_id == 0 {
            *next_request_id = 1;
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
            ExtentUpdate::Progress {
                stream_id,
                extent_id,
                current_offset,
                epoch,
            } => (
                Frame::new(
                    VariableHeader::UpdateExtentProgress {
                        request_id: req_id,
                        stream_id: *stream_id,
                        epoch: *epoch,
                        extent_id: *extent_id,
                        current_offset: Offset(*current_offset),
                    },
                    None,
                ),
                format!("UpdateExtentProgress stream={stream_id}"),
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
        };
        match tokio::time::timeout(rpc_request_timeout, framed.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                warn!("failed to send {desc}: {e}");
                return Err(e);
            }
            Err(_) => {
                warn!("timeout sending {desc}");
                return Err(InternalSnafu {
                    message: format!("timeout sending {desc}"),
                }
                .build());
            }
        }

        match tokio::time::timeout(rpc_request_timeout, framed.next()).await {
            Ok(Some(Ok(resp))) => match resp.variable_header {
                VariableHeader::UpdateExtentAck {
                    request_id,
                    epoch_active,
                    ..
                } if request_id == req_id => {
                    if let ExtentUpdate::Sealed {
                        stream_id,
                        sealed_extent_id,
                        start_offset,
                        end_offset,
                        epoch,
                        ..
                    } = update
                    {
                        store.mark_extent_sm_seal_acked(*stream_id, *sealed_extent_id);
                        if epoch_active {
                            store.enqueue_acked_flush(
                                *stream_id,
                                *sealed_extent_id,
                                *start_offset,
                                *end_offset,
                                *epoch,
                            );
                        }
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
                        Ok(())
                    } else {
                        warn!("SM returned retryable error for {desc} ({error_code:?}): {msg}");
                        Err(InternalSnafu {
                            message: format!("SM error for {desc}: {msg}"),
                        }
                        .build())
                    }
                }
                other => {
                    warn!("unexpected response for {desc}: {:?}", other.opcode());
                    Err(InternalSnafu {
                        message: format!("unexpected response for {desc}: {:?}", other.opcode()),
                    }
                    .build())
                }
            },
            Ok(Some(Err(e))) => {
                warn!("error reading ACK for {desc}: {e}");
                Err(e)
            }
            Ok(None) => {
                warn!("SM connection closed waiting for ACK for {desc}");
                Err(InternalSnafu {
                    message: format!("SM connection closed waiting for ACK for {desc}"),
                }
                .build())
            }
            Err(_) => {
                warn!("timeout waiting for ACK for {desc}");
                Err(InternalSnafu {
                    message: format!("timeout waiting for ACK for {desc}"),
                }
                .build())
            }
        }
    }
}

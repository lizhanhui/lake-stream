use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::errors::StorageError;
use common::types::{Epoch, ErrorCode, ExtentId, StreamId};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{
    MAX_STALE_FLUSH_BACKOFF, StaleFlushState, StreamManagerStore, UNRECOVERABLE_STALE_ATTEMPTS,
};
use crate::metadata::{ExtentBounds, SealedExtentSpan};

impl StreamManagerStore {
    /// UpdateExtent: ordered request-response lifecycle RPCs from EN.
    ///
    /// Dispatches on variant and returns `UpdateExtentAck` / `UpdateExtentError`:
    /// - Sealed: quorum-durable extent was sealed and (optionally) a successor created.
    /// - Progress: periodic offset update for an active extent (observability).
    /// - Flushed: extent was flushed to S3; SM transitions `Sealed -> Flushed` and
    ///   broadcasts ACKed `ForwardFlushed` to alive replicas.
    pub(super) async fn handle_extent_update(&self, frame: Frame) -> Frame {
        match &frame.variable_header {
            VariableHeader::UpdateExtentImmutable {
                request_id,
                stream_id,
                epoch,
                sealed_extent_id,
                start_offset,
                end_offset,
                new_extent_id,
                new_extent_capacity: _,
                first_timestamp_ms,
                max_timestamp_ms,
                producer_state,
            } => {
                info!(
                    "UpdateExtentImmutable: stream={}, epoch={}, sealed_extent={}, range=[{}, {}), new_extent={}",
                    stream_id, epoch, sealed_extent_id, start_offset.0, end_offset.0, new_extent_id
                );
                let _permit = self.stream_gate.acquire(*stream_id).await;
                match self
                    .store
                    .record_extent_sealed(
                        *stream_id,
                        *epoch,
                        *sealed_extent_id,
                        ExtentBounds {
                            start_offset: start_offset.0,
                            end_offset: end_offset.0,
                            first_timestamp_ms: *first_timestamp_ms,
                            max_timestamp_ms: *max_timestamp_ms,
                        },
                        *new_extent_id,
                        producer_state.as_deref(),
                    )
                    .await
                {
                    Ok(epoch_active) => Frame::new(
                        VariableHeader::UpdateExtentAck {
                            request_id: *request_id,
                            stream_id: *stream_id,
                            extent_id: *sealed_extent_id,
                            epoch_active,
                        },
                        None,
                    ),
                    Err(e) => {
                        warn!(
                            "Failed to record extent sealed for stream {:?}: {e}",
                            stream_id
                        );
                        let code = if matches!(e, StorageError::UnknownStream { .. }) {
                            ErrorCode::UnknownStream
                        } else {
                            ErrorCode::InternalError
                        };
                        Frame::update_extent_error(
                            *request_id,
                            *stream_id,
                            code,
                            &format!("record_extent_sealed: {e}"),
                        )
                    }
                }
            }
            VariableHeader::UpdateExtentProgress {
                request_id,
                stream_id,
                epoch,
                extent_id,
                current_offset,
            } => {
                match self
                    .store
                    .record_extent_progress(*stream_id, *epoch, *extent_id, current_offset.0)
                    .await
                {
                    Ok(()) => Frame::new(
                        VariableHeader::UpdateExtentAck {
                            request_id: *request_id,
                            stream_id: *stream_id,
                            extent_id: *extent_id,
                            epoch_active: true,
                        },
                        None,
                    ),
                    Err(e) => {
                        warn!(
                            "Failed to record extent progress for stream {:?}: {e}",
                            stream_id
                        );
                        Frame::update_extent_error(
                            *request_id,
                            *stream_id,
                            ErrorCode::InternalError,
                            &format!("record_extent_progress: {e}"),
                        )
                    }
                }
            }
            VariableHeader::UpdateExtentProgressBatch {
                request_id,
                entries,
            } => match self.store.record_extent_progress_batch(entries).await {
                Ok(()) => Frame::new(
                    VariableHeader::UpdateExtentAck {
                        request_id: *request_id,
                        stream_id: StreamId(0),
                        extent_id: ExtentId(0),
                        epoch_active: true,
                    },
                    None,
                ),
                Err(e) => {
                    warn!(
                        "Failed to record batched extent progress ({} entries): {e}",
                        entries.len()
                    );
                    Frame::update_extent_error(
                        *request_id,
                        StreamId(0),
                        ErrorCode::InternalError,
                        &format!("record_extent_progress_batch: {e}"),
                    )
                }
            },
            VariableHeader::UpdateExtentFlushed {
                request_id,
                stream_id,
                epoch,
                extent_id,
                start_offset,
                end_offset,
                s3_key,
                first_timestamp_ms,
                max_timestamp_ms,
            } => {
                info!(
                    "UpdateExtentFlushed: stream={}, epoch={}, extent={}, start_offset={}, end_offset={}",
                    stream_id, epoch, extent_id, start_offset.0, end_offset.0
                );
                let flush_res = {
                    let _permit = self.stream_gate.acquire(*stream_id).await;
                    self.store
                        .record_extent_flushed(
                            *stream_id,
                            *epoch,
                            *extent_id,
                            ExtentBounds {
                                start_offset: start_offset.0,
                                end_offset: end_offset.0,
                                first_timestamp_ms: *first_timestamp_ms,
                                max_timestamp_ms: *max_timestamp_ms,
                            },
                            s3_key.as_deref(),
                        )
                        .await
                };
                match flush_res {
                    Ok(true) => {
                        // Authoritatively broadcast ACKed ForwardFlushed to all alive replicas
                        // ONLY when MySQL confirmed the extent is Flushed at the exact
                        // authoritative [start_offset, end_offset) for this epoch.
                        self.broadcast_forward_flushed(*stream_id, *epoch, *extent_id)
                            .await;
                        Frame::new(
                            VariableHeader::UpdateExtentAck {
                                request_id: *request_id,
                                stream_id: *stream_id,
                                extent_id: *extent_id,
                                epoch_active: true,
                            },
                            None,
                        )
                    }
                    Ok(false) => {
                        warn!(
                            "Skipping ForwardFlushed broadcast for rejected/stale flush: stream={}, epoch={}, extent={}",
                            stream_id, epoch, extent_id
                        );
                        Frame::new(
                            VariableHeader::UpdateExtentAck {
                                request_id: *request_id,
                                stream_id: *stream_id,
                                extent_id: *extent_id,
                                epoch_active: false,
                            },
                            None,
                        )
                    }
                    Err(e) => {
                        warn!(
                            "Failed to record extent flushed for stream {:?}: {e}",
                            stream_id
                        );
                        let code = if matches!(e, StorageError::UnknownStream { .. }) {
                            ErrorCode::UnknownStream
                        } else {
                            ErrorCode::InternalError
                        };
                        Frame::update_extent_error(
                            *request_id,
                            *stream_id,
                            code,
                            &format!("record_extent_flushed: {e}"),
                        )
                    }
                }
            }
            _ => {
                warn!(
                    "handle_extent_update called with unexpected header: {:?}",
                    frame.opcode()
                );
                Frame::update_extent_error(
                    frame.request_id(),
                    frame.stream_id(),
                    ErrorCode::InternalError,
                    "unexpected UpdateExtent variant",
                )
            }
        }
    }

    /// Deliver ACKed `ForwardFlushed` RPCs to all alive replicas for an extent
    /// with bounded retries (3 attempts, 100ms/200ms backoff).
    pub(super) async fn broadcast_forward_flushed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
    ) {
        let replicas = match self
            .store
            .get_replicas_with_liveness(stream_id, epoch)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!(
                    "broadcast_forward_flushed: failed to get replicas for stream={} epoch={}: {e}",
                    stream_id, epoch
                );
                return;
            }
        };
        for replica in replicas.into_iter().filter(|r| r.is_alive) {
            let pool = self.en_pool.clone();
            let addr = replica.node_addr;
            let sid = stream_id;
            let eid = extent_id;
            let ep = epoch;
            tokio::spawn(async move {
                let backoffs = [Duration::from_millis(100), Duration::from_millis(200)];
                for attempt in 0..3 {
                    let frame = Frame::new(
                        VariableHeader::ForwardFlushed {
                            request_id: pool.alloc_request_id(),
                            stream_id: sid,
                            extent_id: eid,
                            epoch: ep,
                        },
                        None,
                    );
                    match pool.send_request(&addr, frame).await {
                        Ok(resp) if !resp.is_error_response() => return,
                        Ok(resp) => {
                            log::warn!(
                                "broadcast_forward_flushed: {addr} error (attempt {}/3): {}",
                                attempt + 1,
                                resp.error_message(),
                            );
                        }
                        Err(e) => {
                            log::warn!(
                                "broadcast_forward_flushed: failed to deliver to {addr} (attempt {}/3): {e}",
                                attempt + 1,
                            );
                        }
                    }
                    if let Some(delay) = backoffs.get(attempt) {
                        tokio::time::sleep(*delay).await;
                    }
                }
            });
        }
    }

    /// Scan for sealed extents past the staleness threshold and delegate flush
    /// to ALL alive replicas with per-extent exponential backoff and
    /// unrecoverable-extent escalation (`CARBON-016`). Called by `GcController`
    /// (leader only).
    pub async fn flush_stale_extents(&self, threshold_ms: u32) {
        let threshold_secs = (threshold_ms as u64).div_ceil(1000);
        let stale = match self.store.get_stale_immutable_extents(threshold_secs).await {
            Ok(s) => s,
            Err(e) => {
                log::warn!("flush_stale_extents: query failed: {e}");
                return;
            }
        };

        // Prune tracker entries for extents that have since transitioned to Flushed.
        {
            let active_keys: HashSet<(StreamId, ExtentId)> =
                stale.iter().map(|e| (e.stream_id, e.extent_id)).collect();
            let mut tracker = self
                .stale_flush_tracker
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            tracker.retain(|k, _| active_keys.contains(k));
        }

        if stale.is_empty() {
            return;
        }
        log::info!(
            "flush_stale_extents: found {} stale sealed extent(s)",
            stale.len()
        );

        let now = Instant::now();
        let base_backoff_ms = (threshold_ms as u64).clamp(1_000, 15_000);

        for extent in &stale {
            let key = (extent.stream_id, extent.extent_id);

            // Check per-extent backoff window before querying replicas / sending RPCs.
            {
                let tracker = self
                    .stale_flush_tracker
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(state) = tracker.get(&key)
                    && now < state.next_retry_at
                {
                    continue;
                }
            }

            // Query replicas WITH liveness + incarnation check (`CARBON-016`) so dead
            // or in-place-restarted replicas are not dialed repeatedly.
            let replicas = match self
                .store
                .get_replicas_with_liveness(extent.stream_id, extent.epoch)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    log::warn!(
                        "flush_stale_extents: failed to get replicas for stream={} epoch={}: {e}",
                        extent.stream_id,
                        extent.epoch
                    );
                    continue;
                }
            };

            let alive_replicas: Vec<crate::metadata::StreamReplicaRow> = replicas
                .into_iter()
                .filter(|r| r.is_alive)
                .map(|r| crate::metadata::StreamReplicaRow {
                    stream_id: extent.stream_id,
                    epoch: extent.epoch,
                    node_addr: r.node_addr,
                    role: r.role,
                })
                .collect();

            // Update backoff & check unrecoverable escalation threshold.
            let (attempts, should_escalate) = {
                let mut tracker = self
                    .stale_flush_tracker
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let entry = tracker.entry(key).or_insert_with(|| StaleFlushState {
                    attempts: 0,
                    next_retry_at: now,
                    escalated: false,
                });
                entry.attempts = entry.attempts.saturating_add(1);
                let shift = entry.attempts.saturating_sub(1).min(8);
                let backoff = Duration::from_millis(base_backoff_ms.saturating_mul(1u64 << shift))
                    .min(MAX_STALE_FLUSH_BACKOFF);
                entry.next_retry_at = now + backoff;

                let is_unrecoverable =
                    alive_replicas.is_empty() || entry.attempts >= UNRECOVERABLE_STALE_ATTEMPTS;
                let escalate_now = is_unrecoverable && !entry.escalated;
                if escalate_now {
                    entry.escalated = true;
                }
                (entry.attempts, escalate_now)
            };

            if should_escalate {
                self.metrics
                    .unrecoverable_sealed_extents_total
                    .fetch_add(1, Ordering::Relaxed);
                error!(
                    "UNRECOVERABLE_SEALED_EXTENT: stream={} extent={} epoch={} range=[{}, {}) \
                     remains un-flushed after {} stale-flush attempt(s) with {} alive replica(s) — \
                     operator intervention / partial S3 DR inspection required",
                    extent.stream_id,
                    extent.extent_id,
                    extent.epoch,
                    extent.start_offset,
                    extent.end_offset,
                    attempts,
                    alive_replicas.len(),
                );
            }

            if alive_replicas.is_empty() {
                continue;
            }

            self.metrics
                .stale_flushes_delegated_total
                .fetch_add(1, Ordering::Relaxed);
            self.send_flush_extent_to_all_replicas(
                &alive_replicas,
                SealedExtentSpan {
                    stream_id: extent.stream_id,
                    extent_id: extent.extent_id,
                    epoch: extent.epoch,
                    start_offset: extent.start_offset,
                    end_offset: extent.end_offset,
                },
                "flush_stale_extents",
            )
            .await;
        }
    }

    /// Send FlushExtent to ALL alive replicas for a sealed extent.
    ///
    /// Primary outage is a data integrity emergency — all secondaries upload
    /// concurrently to maximize the chance that at least one completes before
    /// further failures. S3 PUT is idempotent so concurrent uploads to the
    /// same key are safe. Includes the dead Primary (best-effort, in case it
    /// recovered). Each send is request-response via `tokio::spawn`.
    pub(crate) async fn send_flush_extent_to_all_replicas(
        &self,
        replicas: &[crate::metadata::StreamReplicaRow],
        span: SealedExtentSpan,
        caller: &str,
    ) {
        let SealedExtentSpan {
            stream_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
        } = span;
        let mut sent_count = 0u32;
        for replica in replicas {
            let pool = self.en_pool.clone();
            let addr = replica.node_addr.clone();
            let sid = stream_id;
            let eid = extent_id;
            let ep = epoch;
            let so = start_offset;
            let eo = end_offset;
            let tag = caller.to_string();
            tokio::spawn(async move {
                let frame = rpc::frame::Frame::new(
                    rpc::frame::VariableHeader::FlushExtent {
                        request_id: pool.alloc_request_id(),
                        stream_id: sid,
                        extent_id: eid,
                        epoch: ep,
                        start_offset: so,
                        end_offset: eo,
                    },
                    None,
                );
                match pool.send_request(&addr, frame).await {
                    Ok(resp) => {
                        log::info!(
                            "{tag}: FlushExtent to {addr} for stream={sid} extent={eid} responded: {:?}",
                            resp.opcode(),
                        );
                    }
                    Err(e) => {
                        log::warn!("{tag}: FlushExtent send to {addr} failed: {e}",);
                    }
                }
            });
            sent_count += 1;
        }
        if sent_count > 0 {
            log::info!(
                "{caller}: dispatched FlushExtent to {sent_count} replica(s) for stream={stream_id} extent={extent_id}",
            );
        } else {
            log::warn!("{caller}: no replicas available for stream={stream_id} extent={extent_id}",);
        }
    }
}

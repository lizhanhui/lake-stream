use std::sync::atomic::Ordering;

use common::types::{Epoch, ErrorCode, ExtentId, ExtentSummary, StorageClass};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{ExtentNodeStore, StreamOps};
use crate::s3_flusher::FlushRequest;
use crate::stream::{Stream, StreamWriterState};

/// Parameters for executing Phase 2 `SealExtentNodeCommit` on a stream.
#[derive(Clone, Copy)]
pub(super) struct SealCommitCmd {
    pub(super) request_id: u32,
    pub(super) extent_id: ExtentId,
    pub(super) epoch: Epoch,
    pub(super) start_offset: u64,
    pub(super) end_offset: u64,
}

impl ExtentNodeStore {
    /// Handle REPORT_EXTENTS: SM queries this EN for all extents it holds for a stream.
    pub(crate) fn handle_report_extents(&self, frame: Frame) -> Frame {
        let (stream_id, epoch) = match &frame.variable_header {
            VariableHeader::ReportExtents {
                stream_id, epoch, ..
            } => (*stream_id, *epoch),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid ReportExtents frame",
                    ExtentId(0),
                );
            }
        };

        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                return Frame::new(
                    VariableHeader::ReportExtentsResp {
                        request_id: frame.request_id(),
                        stream_id,
                        epoch,
                        extents: Vec::new(),
                    },
                    None,
                );
            }
        };

        let extents = stream
            .report_extents(epoch)
            .into_iter()
            .filter(|(eid, ..)| !self.init_pending(stream_id, epoch, *eid))
            .map(
                |(extent_id, start, end_offset, state, first_timestamp_ms, max_timestamp_ms)| {
                    ExtentSummary {
                        extent_id,
                        start_offset: start.0,
                        end_offset,
                        state,
                        first_timestamp_ms,
                        max_timestamp_ms,
                    }
                },
            )
            .collect();

        Frame::new(
            VariableHeader::ReportExtentsResp {
                request_id: frame.request_id(),
                stream_id,
                epoch: stream.epoch(),
                extents,
            },
            None,
        )
    }

    pub(crate) async fn handle_seal(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, epoch, extent_id_from, req_start_offset) =
            match &frame.variable_header {
                VariableHeader::SealExtentNodePrepare {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id_from,
                    start_offset,
                } => (
                    *request_id,
                    *stream_id,
                    *epoch,
                    *extent_id_from,
                    *start_offset,
                ),
                _ => {
                    return Frame::seal_extent_node_resp_error(
                        frame.request_id(),
                        frame.stream_id(),
                        ErrorCode::InternalError,
                        "invalid SealExtentNodePrepare frame",
                    );
                }
            };

        struct ActivePrepareGuard<'a>(&'a ExtentNodeStore);
        impl Drop for ActivePrepareGuard<'_> {
            fn drop(&mut self) {
                self.0.active_seal_prepares.fetch_sub(1, Ordering::AcqRel);
            }
        }

        let (stream_opt, _prepare_guard) = {
            let _control = self.control_lock.lock();
            if self.rejecting_seal_prepare.load(Ordering::Acquire) {
                return Frame::seal_extent_node_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::NodeShuttingDown,
                    "extent node shutting down: rejecting new SealExtentNodePrepare",
                );
            }
            self.active_seal_prepares.fetch_add(1, Ordering::AcqRel);
            let prepare_guard = ActivePrepareGuard(self);
            self.mark_epoch_sealed(stream_id, epoch);
            let stream = self.streams.pin().get(&stream_id).cloned();
            (stream, prepare_guard)
        };
        let Some(stream) = stream_opt else {
            warn!(
                "seal for absent stream {} epoch {}: fenced epoch and returning UnknownStream",
                stream_id, epoch
            );
            return Frame::seal_extent_node_resp_error(
                request_id,
                stream_id,
                ErrorCode::UnknownStream,
                "replica state missing for epoch (node restarted or uninitialized)",
            );
        };

        let response = self
            .submit_stream_op_inline(
                &stream,
                |state| {
                    self.execute_seal_prepare_on_stream(
                        &stream,
                        state,
                        request_id,
                        epoch,
                        extent_id_from,
                        req_start_offset,
                    )
                },
                |reply| StreamOps::SealPrepare {
                    request_id,
                    epoch,
                    extent_id_from,
                    req_start_offset,
                    reply,
                },
            )
            .await
            .unwrap_or_else(|| {
                Frame::seal_extent_node_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    "stream leader cancelled or panicked",
                )
            });
        if let VariableHeader::SealExtentNodeResp { extent_id, .. } = &response.variable_header
            && stream.storage_class().uses_journal()
            && self.init_pending(stream_id, epoch, *extent_id)
            && !self.wait_init(stream_id, epoch, *extent_id).await
        {
            return Frame::seal_extent_node_resp_error(
                request_id,
                stream_id,
                ErrorCode::InternalError,
                "journal initialization was not durable",
            );
        }
        response
    }

    /// Execute Phase 1 `SealExtentNodePrepare` with exclusive single-writer
    /// ownership of `stream` (no `barrier_writers()` needed — all Primary appends
    /// and Secondary forwards serialize through `in_flight`).
    pub(super) fn execute_seal_prepare_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        request_id: u32,
        epoch: Epoch,
        extent_id_from: ExtentId,
        req_start_offset: u64,
    ) -> Frame {
        let stream_id = stream.id;
        stream.mark_epoch_sealed(epoch);

        let view = stream.view();
        let primary_replica = view.primary_replica_at(epoch);
        let is_primary_for_epoch = primary_replica.is_some();
        let is_standalone_for_epoch = primary_replica.is_some_and(|r| r.is_standalone());
        let is_s3 = view.storage_class.uses_s3();
        drop(view);

        let active_id = match stream.mutable_extent_at_epoch(epoch) {
            Some(id) => id,
            None => {
                let (extent_id, start_offset, end_offset, first_timestamp_ms, max_timestamp_ms) =
                    if let Some(sealed) = stream.last_immutable_extent_at_epoch(epoch) {
                        if is_s3 && is_primary_for_epoch {
                            stream.with_extent(sealed.0, |ext| {
                                if !ext.is_flushed() {
                                    ext.mark_seal_flush_pending();
                                    if is_standalone_for_epoch {
                                        ext.mark_standalone_primary();
                                    }
                                }
                            });
                        }
                        sealed
                    } else if let Some(evicted) = stream.last_evicted_extent_at_epoch(epoch) {
                        evicted
                    } else {
                        warn!(
                            "seal for stream {} epoch {}: no extent state for epoch, returning UnknownStream",
                            stream_id, epoch
                        );
                        return Frame::seal_extent_node_resp_error(
                            request_id,
                            stream_id,
                            ErrorCode::UnknownStream,
                            "replica state missing for epoch",
                        );
                    };
                if stream.is_recovered_from_journal_at(epoch) && extent_id.0 < extent_id_from.0 {
                    return Frame::seal_extent_node_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::UnknownStream,
                        "replayed journal does not cover the requested extent",
                    );
                }
                let producer_state = stream.cache_sealed_producer_state_with_state(
                    state,
                    extent_id,
                    end_offset,
                    crate::producer_state::unix_now_ms(),
                    self.producer_id_expiration_ms,
                );
                let predecessors =
                    self.collect_seal_predecessors_on_stream(stream, extent_id_from, extent_id);
                return Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id,
                        start_offset,
                        end_offset,
                        predecessors,
                        first_timestamp_ms,
                        max_timestamp_ms,
                        producer_state,
                        recovered_from_journal: stream.is_recovered_from_journal_at(epoch),
                    },
                    None,
                );
            }
        };

        match stream.seal_with_state(state, active_id, None, self.producer_id_expiration_ms) {
            Some((start_offset, end_offset)) => {
                let sealed_extent_id = active_id;
                let (first_timestamp_ms, max_timestamp_ms) = stream
                    .with_extent(sealed_extent_id, |ext| ext.timestamp_bounds())
                    .flatten()
                    .unwrap_or((0, 0));
                let producer_state = stream
                    .cached_sealed_producer_state(sealed_extent_id, end_offset)
                    .flatten();
                if is_s3 && is_primary_for_epoch {
                    stream.with_extent(sealed_extent_id, |ext| {
                        ext.mark_seal_flush_pending();
                        if is_standalone_for_epoch {
                            ext.mark_standalone_primary();
                        }
                    });
                }

                info!(
                    "sealed extent {} for stream {}, start_offset={start_offset}, end_offset={end_offset}",
                    sealed_extent_id, stream_id
                );
                self.send_forward_checksum(stream_id, sealed_extent_id);

                let predecessors = self.collect_seal_predecessors_on_stream(
                    stream,
                    extent_id_from,
                    sealed_extent_id,
                );

                Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id: sealed_extent_id,
                        start_offset,
                        end_offset,
                        predecessors,
                        first_timestamp_ms,
                        max_timestamp_ms,
                        producer_state,
                        recovered_from_journal: stream.is_recovered_from_journal_at(epoch),
                    },
                    None,
                )
            }
            None => {
                if is_s3 && is_primary_for_epoch {
                    stream.with_extent(active_id, |ext| {
                        if !ext.is_flushed() {
                            ext.mark_seal_flush_pending();
                            if is_standalone_for_epoch {
                                ext.mark_standalone_primary();
                            }
                        }
                    });
                }
                let end_offset = stream.sealed_end_offset(active_id);
                let (start_offset, (first_timestamp_ms, max_timestamp_ms)) = stream
                    .with_extent(active_id, |e| {
                        (e.start_offset.0, e.timestamp_bounds().unwrap_or((0, 0)))
                    })
                    .unwrap_or((req_start_offset, (0, 0)));
                let producer_state = stream.cache_sealed_producer_state_with_state(
                    state,
                    active_id,
                    end_offset,
                    crate::producer_state::unix_now_ms(),
                    self.producer_id_expiration_ms,
                );
                info!(
                    "extent {} for stream {} already sealed, returning end_offset={end_offset} idempotently",
                    active_id, stream_id
                );

                let predecessors =
                    self.collect_seal_predecessors_on_stream(stream, extent_id_from, active_id);

                Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id: active_id,
                        start_offset,
                        end_offset,
                        predecessors,
                        first_timestamp_ms,
                        max_timestamp_ms,
                        producer_state,
                        recovered_from_journal: stream.is_recovered_from_journal_at(epoch),
                    },
                    None,
                )
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn collect_seal_predecessors(
        &self,
        stream_id: common::types::StreamId,
        extent_id_from: ExtentId,
        sealed_extent_id: ExtentId,
    ) -> Vec<ExtentSummary> {
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return Vec::new();
        };
        self.collect_seal_predecessors_on_stream(stream, extent_id_from, sealed_extent_id)
    }

    pub(crate) fn collect_seal_predecessors_on_stream(
        &self,
        stream: &Stream,
        extent_id_from: ExtentId,
        sealed_extent_id: ExtentId,
    ) -> Vec<ExtentSummary> {
        let view = stream.view();
        let mut predecessors = Vec::new();
        let mut eid = extent_id_from;
        while eid.0 < sealed_extent_id.0 {
            if let Some(ext) = view.find_extent(eid) {
                let start_offset = ext.start_offset.0;
                let end_offset = ext.readable_end_offset().0;
                let (first_timestamp_ms, max_timestamp_ms) =
                    ext.timestamp_bounds().unwrap_or((0, 0));
                predecessors.push(ExtentSummary {
                    extent_id: eid,
                    start_offset,
                    end_offset,
                    state: ext.state(),
                    first_timestamp_ms,
                    max_timestamp_ms,
                });
            } else if let Some(ev) = view.evicted.evicted_extents.get(&eid).copied() {
                predecessors.push(ExtentSummary {
                    extent_id: eid,
                    start_offset: ev.start_offset,
                    end_offset: ev.end_offset,
                    state: common::types::ExtentState::Flushed,
                    first_timestamp_ms: ev.first_timestamp_ms,
                    max_timestamp_ms: ev.max_timestamp_ms,
                });
            }
            eid = ExtentId(eid.0 + 1);
        }

        predecessors
    }

    /// Handle FLUSH_EXTENT (0x1B): SM commands this EN to upload a sealed extent
    /// to S3 on behalf of a dead Primary (disaster recovery).
    pub(crate) fn handle_flush_extent(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, extent_id, epoch, start_offset, end_offset) =
            match &frame.variable_header {
                VariableHeader::FlushExtent {
                    request_id,
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset,
                    end_offset,
                } => (
                    *request_id,
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *start_offset,
                    *end_offset,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        "invalid FlushExtent frame",
                        ExtentId(0),
                    );
                }
            };

        let flush_tx = match self.flush_tx {
            Some(ref tx) => tx,
            None => {
                warn!(
                    "FlushExtent: no S3 configured, ignoring stream={} extent={}",
                    stream_id, extent_id,
                );
                return Frame::flush_extent_resp_error(
                    request_id,
                    stream_id,
                    extent_id,
                    ErrorCode::InternalError,
                    "no S3 configured",
                );
            }
        };

        let ready = self
            .streams
            .pin()
            .get(&stream_id)
            .and_then(|s| {
                if s.storage_class() == StorageClass::Memory {
                    return Some(false);
                }
                s.with_extent(extent_id, |ext| {
                    if ext.epoch != epoch {
                        warn!(
                            "FlushExtent: epoch mismatch for stream={} extent={}: frame={}, extent={}",
                            stream_id, extent_id, epoch, ext.epoch,
                        );
                        return false;
                    }
                    if ext.is_corrupt() {
                        error!(
                            "FlushExtent: refusing to flush corrupt extent (CRC32 mismatch): stream={} extent={}",
                            stream_id, extent_id,
                        );
                        return false;
                    }
                    if ext.is_flushed() {
                        return false;
                    }
                    if !ext.is_immutable() {
                        warn!(
                            "FlushExtent: extent is not sealed (unexpected), sealing now: stream={} extent={} end_offset={}",
                            stream_id, extent_id, end_offset,
                        );
                        ext.seal_at(end_offset);
                    } else {
                        let local_end = ext.committed_offset();
                        if local_end != end_offset {
                            warn!(
                                "FlushExtent: local seal offset {} differs from SM offset {}, correcting: stream={} extent={}",
                                local_end, end_offset, stream_id, extent_id,
                            );
                            ext.correct_seal_offset(end_offset);
                        }
                    }
                    true
                })
            })
            .unwrap_or(false);

        if !ready {
            info!(
                "FlushExtent: skipping stream={} extent={} (not found or already flushed)",
                stream_id, extent_id,
            );
            return Frame::new(
                VariableHeader::FlushExtentResp {
                    request_id,
                    stream_id,
                    extent_id,
                },
                None,
            );
        }

        {
            let started = self
                .streams
                .pin()
                .get(&stream_id)
                .map(|s| s.start_flush(extent_id))
                .unwrap_or(false);
            if !started {
                info!(
                    "FlushExtent: already in progress for stream={} extent={}, skipping",
                    stream_id, extent_id,
                );
                return Frame::new(
                    VariableHeader::FlushExtentResp {
                        request_id,
                        stream_id,
                        extent_id,
                    },
                    None,
                );
            }
        }

        if flush_tx
            .try_send(FlushRequest {
                stream_id,
                extent_id,
                start_offset,
                end_offset,
                epoch,
                check_exists_before_put: true,
            })
            .is_err()
        {
            warn!(
                "FlushExtent: flush channel full for stream={} extent={}",
                stream_id, extent_id,
            );
            if let Some(s) = self.streams.pin().get(&stream_id) {
                s.finish_flush(extent_id);
            }
            return Frame::flush_extent_resp_error(
                request_id,
                stream_id,
                extent_id,
                ErrorCode::ResourceExhausted,
                "flush channel full",
            );
        }

        info!(
            "FlushExtent: enqueued DR flush for stream={} extent={} [{}, {})",
            stream_id, extent_id, start_offset, end_offset,
        );

        Frame::new(
            VariableHeader::FlushExtentResp {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        )
    }

    /// Delete any specified S3 objects (failing closed on error so SM retains metadata for retry,
    /// `KB2-003`), then evict in-memory stream state and reclaim arena memory via `StreamOps::Delete`.
    pub(crate) async fn handle_delete_stream(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, s3_keys) = match &frame.variable_header {
            VariableHeader::DeleteStream {
                request_id,
                stream_id,
                s3_keys,
            } => (*request_id, *stream_id, s3_keys.clone()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid DeleteStream frame",
                    ExtentId(0),
                );
            }
        };

        // KB2-003: Delete flushed S3 objects BEFORE returning success or dropping metadata;
        // fail closed if S3 is unconfigured or any delete_object fails so SM keeps metadata for retry.
        if !s3_keys.is_empty() {
            let Some(s3) = self.s3_client.get() else {
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    "ExtentNode has no S3 client configured to delete flushed stream objects",
                );
            };
            let expected_prefix = format!("{}/data/{}/", s3.namespace(), stream_id.0);
            for key in &s3_keys {
                if !key.starts_with(&expected_prefix) || key.contains("..") || key.contains('\0') {
                    return Frame::delete_stream_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::InvalidRequest,
                        &format!(
                            "invalid s3_key '{key}' for stream {stream_id} (expected prefix '{expected_prefix}')"
                        ),
                    );
                }
                if let Err(e) = s3.delete_object(key).await {
                    warn!("DeleteStream({stream_id}): delete_object('{key}') failed: {e}");
                    return Frame::delete_stream_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::InternalError,
                        &format!("failed to delete S3 object '{key}': {e}"),
                    );
                }
            }
        }

        let removed_stream = {
            let _control = self.control_lock.lock();
            self.forward_quarantine.pin().remove(&stream_id);
            self.sealed_epochs.pin().insert(stream_id, u64::MAX);
            let streams = self.streams.pin();
            let removed = streams.remove(&stream_id).cloned();
            if let Some(ref s) = removed {
                s.mark_deleted();
            }
            removed
        };
        if let Some(stream) = removed_stream {
            let drained = self
                .submit_stream_op_inline(
                    &stream,
                    |state| {
                        stream.mark_deleted();
                        stream.deactivate_ack_queue();
                        stream.take_all_extents_with_state(state)
                    },
                    |reply| StreamOps::Delete { reply },
                )
                .await;
            drop(drained);
        }
        self.unpin_journal_stream(stream_id);

        Frame::new(
            VariableHeader::DeleteStreamResp {
                request_id,
                stream_id,
            },
            None,
        )
    }

    /// Handle SealExtentNode phase 2: commit local seal point to SM's
    /// authoritative committed offset.
    pub(crate) async fn handle_seal_commit(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, extent_id, epoch, start_offset, end_offset) =
            match &frame.variable_header {
                VariableHeader::SealExtentNodeCommit {
                    request_id,
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset,
                    end_offset,
                } => (
                    *request_id,
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *start_offset,
                    *end_offset,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        "invalid SealExtentNodeCommit frame",
                        ExtentId(0),
                    );
                }
            };

        let stream_opt = {
            let _control = self.control_lock.lock();
            self.mark_epoch_sealed(stream_id, epoch);
            self.streams.pin().get(&stream_id).cloned()
        };

        let Some(stream) = stream_opt else {
            return Frame::new(
                VariableHeader::SealExtentNodeCommitResp {
                    request_id,
                    stream_id,
                    extent_id,
                },
                None,
            );
        };

        self.submit_stream_op_inline(
            &stream,
            |state| {
                self.execute_seal_commit_on_stream(
                    &stream,
                    state,
                    SealCommitCmd {
                        request_id,
                        extent_id,
                        epoch,
                        start_offset,
                        end_offset,
                    },
                )
            },
            |reply| StreamOps::SealCommit {
                request_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
                reply,
            },
        )
        .await
        .unwrap_or_else(|| {
            Frame::seal_extent_node_resp_error(
                request_id,
                stream_id,
                ErrorCode::InternalError,
                "stream leader cancelled or panicked",
            )
        })
    }

    /// Execute Phase 2 `SealExtentNodeCommit` with exclusive single-writer
    /// ownership of `stream`.
    pub(super) fn execute_seal_commit_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        cmd: SealCommitCmd,
    ) -> Frame {
        let SealCommitCmd {
            request_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
        } = cmd;
        let stream_id = stream.id;
        stream.mark_epoch_sealed(epoch);
        stream.clear_deferred_successor_with_state(state);

        let view = stream.view();
        let cur_epoch = view.epoch;
        let is_s3 = view.storage_class.uses_s3();
        let is_primary_now = view.primary_replica_at(epoch).is_some();
        drop(view);

        if cur_epoch == epoch {
            stream.deactivate_ack_queue();
        }
        if stream.storage_class().uses_journal() {
            for ext in &stream.view().extents {
                if ext.epoch == epoch
                    && (ext.id.0 > extent_id.0
                        || (ext.id == extent_id && end_offset == ext.start_offset.0))
                {
                    self.unpin_journal_extent(stream_id, ext.id);
                }
            }
        }
        stream.prune_superseded_extents_in_epoch_with_state(state, epoch, extent_id);
        if cur_epoch.0 <= epoch.0 {
            stream.truncate_producer_state_with_state(state, end_offset);
        }

        let mut should_flush = false;
        let mut flush_start_offset = start_offset;
        let mut was_primary_for_epoch = is_primary_now;
        stream.with_extent(extent_id, |ext| {
            if ext.epoch != epoch {
                warn!(
                    "SealCommit: epoch mismatch for stream={} extent={}: frame={}, extent={}",
                    stream_id, extent_id, epoch, ext.epoch,
                );
                return;
            }
            if !ext.is_immutable() {
                ext.seal_at(end_offset);
                info!(
                    "SealCommit: sealed extent {} for stream {} at end_offset={}",
                    extent_id, stream_id, end_offset,
                );
            } else {
                ext.correct_seal_offset(end_offset);
            }
            flush_start_offset = ext.start_offset.0;
            ext.mark_quorum_sealed();
            ext.mark_sm_seal_acked();
            if stream.storage_class().uses_journal() && end_offset == flush_start_offset {
                ext.mark_flushed();
            }
            let was_pending = ext.take_seal_flush_pending();
            if was_pending {
                was_primary_for_epoch = true;
            }
            if is_s3
                && !ext.is_flushed()
                && (was_pending
                    || ext.is_flush_authorized()
                    || (was_primary_for_epoch && end_offset > flush_start_offset))
            {
                was_primary_for_epoch = true;
                if end_offset > flush_start_offset {
                    ext.mark_flush_authorized();
                }
                should_flush = true;
            }
        });
        // Re-cache producer state at SM's authoritative `end_offset` after truncation.
        stream.cache_sealed_producer_state_with_state(
            state,
            extent_id,
            end_offset,
            crate::producer_state::unix_now_ms(),
            self.producer_id_expiration_ms,
        );

        let mut flush_enqueue_failed = false;
        if !was_primary_for_epoch && is_s3 {
            // If `RegisterExtent(epoch + 1)` already advanced `view.epoch` AND the
            // committed tail `extent_id` was a `JournalS3` successor no longer
            // present in local RAM after replay, check predecessor extents at `epoch`
            // for pending Phase 1 / journal-recovery flushes so they still upload.
            let has_pending_pred =
                stream
                    .sm_reconciled_unflushed_extents(epoch)
                    .iter()
                    .any(|&(pred_eid, _, _)| {
                        stream
                            .with_extent(pred_eid, |ext| {
                                ext.take_seal_flush_pending() || ext.is_flush_authorized()
                            })
                            .unwrap_or(false)
                    });
            if has_pending_pred || stream.is_recovered_from_journal_at(epoch) {
                was_primary_for_epoch = true;
            }
        }
        if let Some(ref tx) = self.flush_tx {
            if is_s3 && was_primary_for_epoch {
                for (pred_eid, pred_start, pred_end) in
                    stream.sm_reconciled_unflushed_extents(epoch)
                {
                    if pred_eid.0 < extent_id.0 && pred_end > pred_start {
                        stream.mark_extent_quorum_sealed(pred_eid);
                        stream.mark_extent_sm_seal_acked(pred_eid);
                        stream.mark_extent_flush_authorized(pred_eid);
                        if stream.start_flush(pred_eid)
                            && tx
                                .try_send(FlushRequest {
                                    stream_id,
                                    extent_id: pred_eid,
                                    start_offset: pred_start,
                                    end_offset: pred_end,
                                    epoch,
                                    check_exists_before_put: false,
                                })
                                .is_err()
                        {
                            stream.finish_flush(pred_eid);
                            flush_enqueue_failed = true;
                        }
                    }
                }
            }
            if should_flush
                && stream.start_flush(extent_id)
                && tx
                    .try_send(FlushRequest {
                        stream_id,
                        extent_id,
                        start_offset: flush_start_offset,
                        end_offset,
                        epoch,
                        check_exists_before_put: false,
                    })
                    .is_err()
            {
                stream.finish_flush(extent_id);
                stream.with_extent(extent_id, |ext| ext.mark_seal_flush_pending());
                flush_enqueue_failed = true;
            }
        }

        if flush_enqueue_failed {
            warn!(
                "SealCommit: flush channel full for stream={} extent={} epoch={}; returning error for retry",
                stream_id, extent_id, epoch
            );
            return Frame::seal_extent_node_resp_error(
                request_id,
                stream_id,
                ErrorCode::ResourceExhausted,
                "flush channel full during SealExtentNodeCommit",
            );
        }

        Frame::new(
            VariableHeader::SealExtentNodeCommitResp {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        )
    }
}

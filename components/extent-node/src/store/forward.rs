use std::sync::atomic::Ordering;

use common::config::DEFAULT_MAX_EXTENT_CAPACITY;
use common::types::{Epoch, ExtentId, Offset, StreamId};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::oneshot;

use super::{ExtentNodeStore, ForwardJob, StreamJob};
use crate::metrics::EnLatencyPhase;
use crate::stream::{ForwardInitOutcome, SecondaryGate, Stream, StreamWriterState};

impl ExtentNodeStore {
    fn init_forward_target(frame: &Frame) -> Option<(ExtentId, Option<Epoch>)> {
        match &frame.variable_header {
            VariableHeader::Forward {
                extent_id, epoch, ..
            }
            | VariableHeader::ForwardBatch {
                extent_id, epoch, ..
            } => Some((*extent_id, Some(*epoch))),
            VariableHeader::ForwardChecksum { extent_id, .. } => Some((*extent_id, None)),
            _ => None,
        }
    }

    fn record_secondary_forward(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        started: Option<fastant::Instant>,
    ) {
        if let Some(started) = started {
            self.metrics.latency.record(
                EnLatencyPhase::SecondaryForward,
                stream_id,
                epoch,
                started.elapsed(),
            );
        }
    }

    /// Send the one-shot init before the first replication event for an extent (lock-free).
    pub(crate) fn send_forward_with_init(&self, stream: &Stream, event: Frame) {
        if let Some((extent_id, epoch)) = Self::init_forward_target(&event) {
            stream.send_forward_with_init(extent_id, epoch, event);
        } else {
            stream.send_forward(event);
        }
    }

    // ── Secondary Forward* async entrypoints (single-writer `in_flight`) ──

    /// Handle `ForwardInitExtent` through `stream`'s single-writer `in_flight` pipeline.
    ///
    /// Inline fast path (`prev == 0`): executes on stack with zero allocation.
    /// Contended path (`prev > 0`): enqueues `StreamJob::Forward(ForwardJob::InitExtent)`
    /// onto `job_tx` to preserve strict FIFO ordering.
    pub(crate) async fn handle_forward_init_extent(&self, frame: Frame) {
        let (stream_id, extent_id, epoch, extent_capacity) = match &frame.variable_header {
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id,
                epoch,
                extent_capacity,
                ..
            } => (*stream_id, *extent_id, *epoch, *extent_capacity),
            _ => return,
        };

        if !(common::config::MIN_EXTENT_CAPACITY_FLOOR..=DEFAULT_MAX_EXTENT_CAPACITY)
            .contains(&extent_capacity)
        {
            warn!(
                "invalid ForwardInitExtent extent_capacity={extent_capacity} for stream={}, extent={}, epoch={} — quarantining",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }
        if self.is_epoch_sealed(stream_id, epoch) {
            warn!(
                "ignoring ForwardInitExtent for sealed epoch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            return;
        }
        if self.forwarding_quarantined(stream_id, epoch) {
            warn!(
                "ignoring ForwardInitExtent for quarantined epoch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            return;
        }

        let drain_leader = {
            let streams = self.streams.pin();
            let Some(stream) = streams.get(&stream_id) else {
                warn!(
                    "ignoring ForwardInitExtent for unregistered stream={}, extent={}, epoch={} — quarantining",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return;
            };
            match stream.try_acquire_leader(1) {
                Ok(mut guard) => {
                    guard.with_state_mut(|state| {
                        self.execute_forward_init_extent_on_stream(stream, state, &frame);
                    });
                    guard.finish()
                }
                Err(_) => {
                    let _ = stream
                        .job_tx()
                        .send(StreamJob::Forward(ForwardJob::InitExtent { frame }));
                    return;
                }
            }
        };

        if let Some(leader) = drain_leader {
            let seals = self.drain_follower_jobs_on_stream(leader);
            for outcome in &seals {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
        }
    }

    /// Execute `ForwardInitExtent` under exclusive single-writer ownership.
    pub(super) fn execute_forward_init_extent_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        frame: &Frame,
    ) {
        let (stream_id, extent_id, epoch, start_offset, extent_capacity, timestamp_type) =
            match &frame.variable_header {
                VariableHeader::ForwardInitExtent {
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset,
                    extent_capacity,
                    timestamp_type,
                    ..
                } => (
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *start_offset,
                    *extent_capacity,
                    *timestamp_type,
                ),
                _ => return,
            };

        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return;
        }

        match stream.apply_forward_init_extent_with_state(
            state,
            extent_id,
            epoch,
            start_offset,
            extent_capacity,
            timestamp_type,
        ) {
            ForwardInitOutcome::Sealed => {
                warn!(
                    "ignoring ForwardInitExtent for sealed epoch: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
            }
            ForwardInitOutcome::IgnoredStaleOrConflicting => {
                warn!(
                    "ignoring stale/conflicting ForwardInitExtent: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
            }
            ForwardInitOutcome::Duplicate => {}
            ForwardInitOutcome::Quarantine { reason } => {
                warn!(
                    "ForwardInitExtent rejected ({reason}); quarantining stream={}, extent={}, start_offset={}, epoch={}, capacity={}",
                    stream_id, extent_id, start_offset, epoch, extent_capacity,
                );
                self.quarantine_forwarding(stream_id, epoch);
            }
            ForwardInitOutcome::QuarantineCrcMismatch { prev_eid } => {
                error!(
                    "CRC32 checksum mismatch (on successor init) — marking extent corrupt and quarantining: stream={}, extent={}",
                    stream_id, prev_eid,
                );
                self.quarantine_forwarding(stream_id, epoch);
            }
            ForwardInitOutcome::Applied { prev_eid } => {
                info!(
                    "ForwardInitExtent (rollover): stream={}, prev={}, extent={}, start_offset={}, capacity={}",
                    stream_id, prev_eid, extent_id, start_offset, extent_capacity,
                );
            }
        }
    }

    /// Handle single-record `Forward` through `stream`'s single-writer `in_flight` pipeline.
    pub(crate) async fn handle_forward(&self, frame: Frame) -> Option<Frame> {
        let (stream_id, extent_id, epoch) = match &frame.variable_header {
            VariableHeader::Forward {
                stream_id,
                extent_id,
                epoch,
                ..
            } => (*stream_id, *extent_id, *epoch),
            _ => return None,
        };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }
        let started = self
            .metrics
            .latency
            .detailed_enabled()
            .then(fastant::Instant::now);

        #[allow(clippy::large_enum_variant)]
        enum Step {
            Inline(Option<Frame>, Option<crate::stream::OwnedLeaderGuard>),
            Queued(oneshot::Receiver<Option<Frame>>),
        }

        let step = {
            let streams = self.streams.pin();
            let Some(stream) = streams.get(&stream_id) else {
                warn!(
                    "Forward for unknown stream {}, extent {} — missing ForwardInitExtent?",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            };
            match stream.try_acquire_leader(1) {
                Ok(mut guard) => {
                    let resp = guard.with_state_mut(|state| {
                        self.execute_forward_on_stream(stream, state, &frame)
                    });
                    Step::Inline(resp, guard.finish())
                }
                Err(_) => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    let _ = stream.job_tx().send(StreamJob::Forward(ForwardJob::Single {
                        frame,
                        reply: reply_tx,
                    }));
                    Step::Queued(reply_rx)
                }
            }
        };

        let resp = match step {
            Step::Inline(resp, Some(leader)) => {
                let seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
                resp
            }
            Step::Inline(resp, None) => resp,
            Step::Queued(rx) => rx.await.ok().flatten(),
        };
        self.record_secondary_forward(stream_id, epoch, started);
        resp
    }

    pub(super) fn execute_forward_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        frame: &Frame,
    ) -> Option<Frame> {
        let (stream_id, extent_id, epoch, offset, byte_pos, offset_span, timestamp_ms, sequence) =
            match &frame.variable_header {
                VariableHeader::Forward {
                    stream_id,
                    extent_id,
                    epoch,
                    offset,
                    byte_pos,
                    offset_span,
                    timestamp_ms,
                    sequence,
                } => (
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *offset,
                    *byte_pos,
                    *offset_span,
                    *timestamp_ms,
                    *sequence,
                ),
                _ => return None,
            };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        let payload_slice = frame.payload.as_deref().unwrap_or(&[]);
        match stream.replicate_as_secondary_with_state(
            state,
            extent_id,
            epoch,
            offset,
            byte_pos,
            offset_span,
            timestamp_ms,
            payload_slice,
        ) {
            Ok(SecondaryGate::Sealed) => None,
            Ok(SecondaryGate::Mismatch) => {
                warn!(
                    "Forward rejected for role/epoch/extent mismatch: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
            }
            Ok(SecondaryGate::Applied(res)) => {
                if sequence.is_enabled() {
                    stream.record_producer_committed_with_state(
                        state,
                        sequence,
                        offset.0,
                        offset_span,
                        timestamp_ms,
                        crate::producer_state::unix_now_ms(),
                        self.producer_id_expiration_ms,
                    );
                }
                self.metrics
                    .secondary_appends_total
                    .fetch_add(1, Ordering::Relaxed);
                self.metrics
                    .secondary_append_bytes_total
                    .fetch_add(payload_slice.len() as u64, Ordering::Relaxed);

                match res.checksum_status {
                    Some(true) => {
                        info!(
                            "CRC32 checksum verified (deferred): stream={}, extent={}",
                            stream_id, extent_id,
                        );
                    }
                    Some(false) => {
                        error!(
                            "CRC32 checksum mismatch (deferred) — marking extent corrupt and quarantining: stream={}, extent={}",
                            stream_id, extent_id,
                        );
                        stream.with_extent(extent_id, |ext| ext.mark_corrupt());
                        self.quarantine_forwarding(stream_id, epoch);
                        return None;
                    }
                    None => {}
                }

                let watermark = res.last_offset?;
                Some(Frame::new(
                    VariableHeader::Watermark {
                        stream_id,
                        extent_id,
                        epoch,
                        offset: watermark,
                    },
                    None,
                ))
            }
            Err(e) => {
                warn!(
                    "Forward replicate failed for stream={}, extent={}: {}",
                    stream_id, extent_id, e,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
            }
        }
    }

    /// Handle a batch of `Forward` frames targeting the same `(stream_id, extent_id, epoch)`
    /// through `stream`'s single-writer `in_flight` pipeline.
    pub(crate) async fn handle_forward_batch(&self, frames: &[Frame]) -> Option<Frame> {
        if frames.is_empty() {
            return None;
        }
        if frames.len() == 1 {
            return self.handle_forward(frames[0].clone()).await;
        }

        let (stream_id, extent_id, epoch) = match &frames[0].variable_header {
            VariableHeader::Forward {
                stream_id,
                extent_id,
                epoch,
                ..
            } => (*stream_id, *extent_id, *epoch),
            _ => return None,
        };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }
        let started = self
            .metrics
            .latency
            .detailed_enabled()
            .then(fastant::Instant::now);

        #[allow(clippy::large_enum_variant)]
        enum Step {
            Inline(Option<Frame>, Option<crate::stream::OwnedLeaderGuard>),
            Queued(oneshot::Receiver<Option<Frame>>),
        }

        let step = {
            let streams = self.streams.pin();
            let Some(stream) = streams.get(&stream_id) else {
                warn!(
                    "Forward batch for unknown stream {}, extent {} — missing ForwardInitExtent?",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            };
            match stream.try_acquire_leader(1) {
                Ok(mut guard) => {
                    let resp = guard.with_state_mut(|state| {
                        self.execute_forward_batch_on_stream(stream, state, frames)
                    });
                    Step::Inline(resp, guard.finish())
                }
                Err(_) => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    let _ = stream.job_tx().send(StreamJob::Forward(ForwardJob::Batch {
                        frames: frames.to_vec(),
                        reply: reply_tx,
                    }));
                    Step::Queued(reply_rx)
                }
            }
        };

        let resp = match step {
            Step::Inline(resp, Some(leader)) => {
                let seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
                resp
            }
            Step::Inline(resp, None) => resp,
            Step::Queued(rx) => rx.await.ok().flatten(),
        };
        self.record_secondary_forward(stream_id, epoch, started);
        resp
    }

    pub(super) fn execute_forward_batch_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        frames: &[Frame],
    ) -> Option<Frame> {
        let (stream_id, extent_id, epoch) = match &frames[0].variable_header {
            VariableHeader::Forward {
                stream_id,
                extent_id,
                epoch,
                ..
            } => (*stream_id, *extent_id, *epoch),
            _ => return None,
        };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        type ForwardEntry<'a> = (Offset, u64, u32, u64, &'a [u8]);
        let mut records: smallvec::SmallVec<[ForwardEntry<'_>; 32]> =
            smallvec::SmallVec::with_capacity(frames.len());
        let mut seqs: smallvec::SmallVec<[(common::types::EntrySequence, u64, u32, u64); 32]> =
            smallvec::SmallVec::new();
        for frame in frames {
            match &frame.variable_header {
                VariableHeader::Forward {
                    stream_id: s,
                    extent_id: e,
                    epoch: ep,
                    offset,
                    byte_pos,
                    offset_span,
                    timestamp_ms,
                    sequence,
                } if *s == stream_id && *e == extent_id && *ep == epoch => {
                    let payload = frame.payload.as_deref().unwrap_or(&[]);
                    records.push((*offset, *byte_pos, *offset_span, *timestamp_ms, payload));
                    if sequence.is_enabled() {
                        seqs.push((*sequence, offset.0, *offset_span, *timestamp_ms));
                    }
                }
                _ => {
                    self.quarantine_forwarding(stream_id, epoch);
                    return None;
                }
            }
        }

        match stream.replicate_batch_as_secondary_with_state(state, extent_id, epoch, &records) {
            Ok(SecondaryGate::Sealed) => None,
            Ok(SecondaryGate::Mismatch) => {
                warn!(
                    "Forward batch rejected for role/epoch/extent mismatch: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
            }
            Ok(SecondaryGate::Applied(res)) => {
                if !seqs.is_empty() {
                    let now_ms = crate::producer_state::unix_now_ms();
                    for (seq, off, span, ts) in seqs {
                        stream.record_producer_committed_with_state(
                            state,
                            seq,
                            off,
                            span,
                            ts,
                            now_ms,
                            self.producer_id_expiration_ms,
                        );
                    }
                }
                self.metrics
                    .secondary_appends_total
                    .fetch_add(res.entry_count as u64, Ordering::Relaxed);
                self.metrics
                    .secondary_append_bytes_total
                    .fetch_add(res.total_bytes, Ordering::Relaxed);

                match res.checksum_status {
                    Some(true) => {
                        info!(
                            "CRC32 checksum verified (deferred): stream={}, extent={}",
                            stream_id, extent_id,
                        );
                    }
                    Some(false) => {
                        error!(
                            "CRC32 checksum mismatch (deferred) — marking extent corrupt and quarantining: stream={}, extent={}",
                            stream_id, extent_id,
                        );
                        stream.with_extent(extent_id, |ext| ext.mark_corrupt());
                        self.quarantine_forwarding(stream_id, epoch);
                        return None;
                    }
                    None => {}
                }

                let watermark = res.last_offset?;
                Some(Frame::new(
                    VariableHeader::Watermark {
                        stream_id,
                        extent_id,
                        epoch,
                        offset: watermark,
                    },
                    None,
                ))
            }
            Err(e) => {
                warn!(
                    "Forward batch replicate failed for stream={}, extent={}: {}",
                    stream_id, extent_id, e,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
            }
        }
    }

    /// Handle `ForwardBatch` through `stream`'s single-writer `in_flight` pipeline.
    pub(crate) async fn handle_forward_batch_frame(&self, frame: Frame) -> Option<Frame> {
        let started = self
            .metrics
            .latency
            .detailed_enabled()
            .then(fastant::Instant::now);
        let (stream_id, extent_id, epoch) = match &frame.variable_header {
            VariableHeader::ForwardBatch {
                stream_id,
                extent_id,
                epoch,
                ..
            } => (*stream_id, *extent_id, *epoch),
            _ => return None,
        };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        #[allow(clippy::large_enum_variant)]
        enum Step {
            Inline(Option<Frame>, Option<crate::stream::OwnedLeaderGuard>),
            Queued(oneshot::Receiver<Option<Frame>>),
        }

        let step = {
            let streams = self.streams.pin();
            let Some(stream) = streams.get(&stream_id) else {
                warn!(
                    "ForwardBatch for unknown stream {}, extent {} — missing ForwardInitExtent?",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            };
            match stream.try_acquire_leader(1) {
                Ok(mut guard) => {
                    let resp = guard.with_state_mut(|state| {
                        self.execute_forward_batch_frame_on_stream(stream, state, &frame)
                    });
                    Step::Inline(resp, guard.finish())
                }
                Err(_) => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    let _ = stream
                        .job_tx()
                        .send(StreamJob::Forward(ForwardJob::BatchFrame {
                            frame,
                            reply: reply_tx,
                        }));
                    Step::Queued(reply_rx)
                }
            }
        };

        let resp = match step {
            Step::Inline(resp, Some(leader)) => {
                let seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
                resp
            }
            Step::Inline(resp, None) => resp,
            Step::Queued(rx) => rx.await.ok().flatten(),
        };
        self.record_secondary_forward(stream_id, epoch, started);
        resp
    }

    pub(super) fn execute_forward_batch_frame_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        frame: &Frame,
    ) -> Option<Frame> {
        let (
            stream_id,
            extent_id,
            epoch,
            start_offset,
            start_byte_pos,
            entry_count,
            expected_offset_span,
            sequences,
        ) = match &frame.variable_header {
            VariableHeader::ForwardBatch {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                start_byte_pos,
                entry_count,
                offset_span,
                sequences,
            } => (
                *stream_id,
                *extent_id,
                *epoch,
                *start_offset,
                *start_byte_pos,
                *entry_count,
                *offset_span,
                sequences.as_slice(),
            ),
            _ => return None,
        };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        let raw_entries = frame.payload.as_deref().unwrap_or(&[]);
        match stream.replicate_raw_batch_as_secondary_with_state(
            state,
            extent_id,
            epoch,
            start_offset,
            start_byte_pos,
            entry_count,
            expected_offset_span,
            raw_entries,
        ) {
            Ok(SecondaryGate::Sealed) => None,
            Ok(SecondaryGate::Mismatch) => {
                warn!(
                    "ForwardBatch rejected for role/epoch/extent mismatch: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
            }
            Ok(SecondaryGate::Applied(res)) => {
                if !sequences.is_empty() {
                    stream.record_producer_batch_committed_with_state(
                        state,
                        sequences,
                        start_offset.0,
                        raw_entries,
                        entry_count,
                        common::types::TimestampType::CreateTime,
                        0,
                        crate::producer_state::unix_now_ms(),
                        self.producer_id_expiration_ms,
                    );
                }
                self.metrics
                    .secondary_appends_total
                    .fetch_add(res.entry_count as u64, Ordering::Relaxed);
                self.metrics
                    .secondary_append_bytes_total
                    .fetch_add(res.total_bytes, Ordering::Relaxed);

                match res.checksum_status {
                    Some(true) => {
                        info!(
                            "CRC32 checksum verified (deferred): stream={}, extent={}",
                            stream_id, extent_id,
                        );
                    }
                    Some(false) => {
                        error!(
                            "CRC32 checksum mismatch (deferred) — marking extent corrupt and quarantining: stream={}, extent={}",
                            stream_id, extent_id,
                        );
                        stream.with_extent(extent_id, |ext| ext.mark_corrupt());
                        self.quarantine_forwarding(stream_id, epoch);
                        return None;
                    }
                    None => {}
                }

                let watermark = res.last_offset?;
                Some(Frame::new(
                    VariableHeader::Watermark {
                        stream_id,
                        extent_id,
                        epoch,
                        offset: watermark,
                    },
                    None,
                ))
            }
            Err(e) => {
                warn!(
                    "ForwardBatch replicate failed for stream={}, extent={}: {}",
                    stream_id, extent_id, e,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
            }
        }
    }

    /// Handle `ForwardChecksum` through `stream`'s single-writer `in_flight` pipeline.
    pub(crate) async fn handle_forward_checksum(&self, frame: Frame) {
        let (stream_id, extent_id, epoch) = match &frame.variable_header {
            VariableHeader::ForwardChecksum {
                stream_id,
                extent_id,
                epoch,
                ..
            } => (*stream_id, *extent_id, *epoch),
            _ => return,
        };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return;
        }

        let drain_leader = {
            let guard = self.streams.pin();
            let Some(stream) = guard.get(&stream_id) else {
                warn!(
                    "ForwardChecksum for unknown stream {}, extent {}",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return;
            };
            match stream.try_acquire_leader(1) {
                Ok(mut leader) => {
                    leader.with_state_mut(|state| {
                        self.execute_forward_checksum_on_stream(stream, state, &frame);
                    });
                    leader.finish()
                }
                Err(_) => {
                    let _ = stream
                        .job_tx()
                        .send(StreamJob::Forward(ForwardJob::Checksum { frame }));
                    return;
                }
            }
        };

        if let Some(leader) = drain_leader {
            let seals = self.drain_follower_jobs_on_stream(leader);
            for outcome in &seals {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
        }
    }

    pub(super) fn execute_forward_checksum_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        frame: &Frame,
    ) {
        let (stream_id, extent_id, epoch, primary_crc32, primary_committed_bytes) =
            match &frame.variable_header {
                VariableHeader::ForwardChecksum {
                    stream_id,
                    extent_id,
                    epoch,
                    checksum,
                    committed_bytes,
                } => (*stream_id, *extent_id, *epoch, *checksum, *committed_bytes),
                _ => return,
            };
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return;
        }

        let mut crc_mismatch = false;
        match stream.with_extent_writer_as_secondary_with_state(state, extent_id, epoch, |extent| {
            extent.store_primary_checksum_with_bytes(primary_crc32, primary_committed_bytes);
            match extent.try_verify_checksum() {
                Some(true) => {
                    info!(
                        "CRC32 checksum verified: stream={}, extent={}, crc32={:#010x}, bytes={}",
                        stream_id, extent_id, primary_crc32, primary_committed_bytes,
                    );
                }
                Some(false) => {
                    error!(
                        "CRC32 checksum mismatch — marking extent corrupt and quarantining: stream={}, extent={}, \
                         primary_crc32={:#010x}, primary_bytes={}",
                        stream_id, extent_id, primary_crc32, primary_committed_bytes,
                    );
                    extent.mark_corrupt();
                    crc_mismatch = true;
                }
                None => {
                    info!(
                        "ForwardChecksum stored (deferred): stream={}, extent={}, \
                         crc32={:#010x}, bytes={} — waiting for remaining records",
                        stream_id, extent_id, primary_crc32, primary_committed_bytes,
                    );
                }
            }
        }) {
            SecondaryGate::Sealed => {}
            SecondaryGate::Mismatch => {
                warn!(
                    "ForwardChecksum rejected for role/epoch mismatch: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
            }
            SecondaryGate::Applied(None) => {
                warn!(
                    "ForwardChecksum for already-evicted/unknown extent {} on stream {} epoch {}; ignoring without quarantine",
                    extent_id, stream_id, epoch,
                );
            }
            SecondaryGate::Applied(Some(())) => {
                if crc_mismatch {
                    self.quarantine_forwarding(stream_id, epoch);
                }
            }
        }
    }

    /// Handle `ForwardFlushed` through `stream`'s single-writer `in_flight` pipeline.
    pub(crate) async fn handle_forward_flushed(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, extent_id) = match &frame.variable_header {
            VariableHeader::ForwardFlushed {
                request_id,
                stream_id,
                extent_id,
                ..
            } => (*request_id, *stream_id, *extent_id),
            _ => {
                return Frame::new(
                    VariableHeader::ForwardFlushedAck {
                        request_id: frame.request_id(),
                        stream_id: frame.stream_id(),
                        extent_id: frame.extent_id(),
                    },
                    None,
                );
            }
        };

        let ack = Frame::new(
            VariableHeader::ForwardFlushedAck {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        );

        #[allow(clippy::large_enum_variant)]
        enum Step {
            Inline(Frame, Option<crate::stream::OwnedLeaderGuard>),
            Queued(oneshot::Receiver<Frame>),
        }

        let step = {
            let guard = self.streams.pin();
            let Some(stream) = guard.get(&stream_id) else {
                warn!(
                    "ForwardFlushed for unknown stream {}, extent {}",
                    stream_id, extent_id,
                );
                return ack;
            };
            match stream.try_acquire_leader(1) {
                Ok(mut leader) => {
                    let resp = leader.with_state_mut(|state| {
                        self.execute_forward_flushed_on_stream(stream, state, &frame)
                    });
                    Step::Inline(resp, leader.finish())
                }
                Err(_) => {
                    let (reply_tx, reply_rx) = oneshot::channel();
                    let _ = stream
                        .job_tx()
                        .send(StreamJob::Forward(ForwardJob::Flushed {
                            frame,
                            reply: reply_tx,
                        }));
                    Step::Queued(reply_rx)
                }
            }
        };

        match step {
            Step::Inline(resp, Some(leader)) => {
                let seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
                resp
            }
            Step::Inline(resp, None) => resp,
            Step::Queued(rx) => rx.await.unwrap_or_else(|_| {
                Frame::update_extent_error(
                    request_id,
                    stream_id,
                    common::types::ErrorCode::InternalError,
                    "stream leader cancelled or panicked",
                )
            }),
        }
    }

    pub(super) fn execute_forward_flushed_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        frame: &Frame,
    ) -> Frame {
        let (request_id, stream_id, extent_id, epoch) = match &frame.variable_header {
            VariableHeader::ForwardFlushed {
                request_id,
                stream_id,
                extent_id,
                epoch,
            } => (*request_id, *stream_id, *extent_id, *epoch),
            _ => {
                return Frame::new(
                    VariableHeader::ForwardFlushedAck {
                        request_id: frame.request_id(),
                        stream_id: frame.stream_id(),
                        extent_id: frame.extent_id(),
                    },
                    None,
                );
            }
        };

        match stream.mark_extent_flushed_with_state(state, extent_id, Some(epoch)) {
            Some(true) => {
                info!(
                    "ForwardFlushed: stream={}, extent={} — marked flushed and evicted excess extents",
                    stream_id, extent_id,
                );
                let _ = self.try_resume_deferred_successor_on_stream(stream_id, stream, state);
            }
            Some(false) => {
                warn!(
                    "ForwardFlushed epoch mismatch: stream={}, extent={}, frame_epoch={}",
                    stream_id, extent_id, epoch,
                );
            }
            None => {
                warn!(
                    "ForwardFlushed for unknown extent {} on stream {}",
                    extent_id, stream_id,
                );
            }
        }

        Frame::new(
            VariableHeader::ForwardFlushedAck {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        )
    }
}

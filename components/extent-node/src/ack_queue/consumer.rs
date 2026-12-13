use std::collections::VecDeque;
use std::time::Duration;

use common::types::{ErrorCode, ExtentId, Offset};
use crossbeam_channel::Receiver;
use fastant::Instant;
use log::warn;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;

use super::{
    AckCtrl, MAX_SECONDARIES, NONE_U64, PendingAck, PendingSealBarrier,
    is_seal_barrier_satisfied_at,
};
use crate::metrics::{EnLatencyPhase, EnLatencyStats};

/// Consumer-side state accessed exclusively by the active flat-combining drainer.
pub(super) struct AckQueueConsumer {
    pub(super) rx: Receiver<PendingAck>,
    pub(super) ctrl_rx: Receiver<AckCtrl>,
    pub(super) pending: VecDeque<PendingAck>,
    pub(super) pending_seals: VecDeque<PendingSealBarrier>,
    pub(super) extents: [Option<ExtentId>; MAX_SECONDARIES],
    pub(super) acked: [u64; MAX_SECONDARIES],
    pub(super) stall_observed_at: [Option<(u64, Instant)>; MAX_SECONDARIES],
    pub(super) required_acks: u32,
    pub(super) replication_timeout: Duration,
}

impl AckQueueConsumer {
    pub(super) fn fail_all_pending(&mut self, message: &str) {
        self.receive_pending();
        self.pending_seals.clear();
        self.stall_observed_at = [None; MAX_SECONDARIES];
        while let Some(ack) = self.pending.pop_front() {
            let frame = Frame::append_ack_error(
                ack.request_id,
                ack.stream_id,
                ack.epoch,
                ack.extent_id,
                ErrorCode::NotPrimary,
                message,
            );
            let _ = ack.response_tx.try_send(frame);
        }
    }

    #[inline]
    pub(super) fn receive_pending(&mut self) {
        while let Ok(ack) = self.rx.try_recv() {
            self.pending.push_back(ack);
        }
    }

    /// Compute the quorum offset: the highest offset where at least
    /// `required_acks` secondaries have confirmed.
    #[inline]
    pub(super) fn compute_quorum_offset(&self) -> Option<u64> {
        if self.required_acks == 0 {
            return None; // RF=1, no quorum needed
        }
        let required = self.required_acks as usize;

        let mut offsets = [0u64; MAX_SECONDARIES];
        let mut count = 0;
        for &value in self.acked.iter() {
            if value != NONE_U64 {
                offsets[count] = value;
                count += 1;
            }
        }
        if count < required {
            return None;
        }

        // Fast path for RF=2 / RF=3 (required=1): return the max.
        if required == 1 {
            return Some(offsets[..count].iter().copied().max().unwrap_or(0));
        }

        // General case: sort descending, pick the required-th highest.
        let slice = &mut offsets[..count];
        slice.sort_unstable_by(|a, b| b.cmp(a));
        slice.get(required - 1).copied()
    }

    /// Record a cumulative ACK from a secondary; returns `true` if `acked[idx]` changed.
    #[inline]
    pub(super) fn apply_watermark(
        &mut self,
        secondary: u8,
        extent_id: ExtentId,
        offset: u64,
    ) -> bool {
        let idx = secondary as usize;
        debug_assert!(
            idx < MAX_SECONDARIES,
            "secondary_index {} exceeds MAX_SECONDARIES {}",
            idx,
            MAX_SECONDARIES,
        );
        if idx >= MAX_SECONDARIES {
            return false;
        }
        if let Some(prev_extent) = self.extents[idx]
            && extent_id.0 < prev_extent.0
        {
            // Delayed watermark from an older extent must never regress `acked[idx]`.
            return false;
        }
        let current = self.acked[idx];
        if current != NONE_U64 && offset <= current {
            if self.extents[idx].is_none_or(|prev| extent_id.0 > prev.0) {
                self.extents[idx] = Some(extent_id);
            }
            return false;
        }
        self.extents[idx] = Some(extent_id);
        self.acked[idx] = offset;
        true
    }

    /// Drain all pending ACKs covered by hoisted `quorum_offset`, then sweep expired entries.
    pub(super) fn drain_quorum_with_max_expired(
        &mut self,
        quorum_offset: Option<u64>,
        latency_stats: Option<&EnLatencyStats>,
    ) -> (usize, Option<u64>) {
        let mut expired = 0usize;
        let mut max_expired_offset: Option<u64> = None;

        if let Some(quorum_off) = quorum_offset {
            let record_now = latency_stats
                .filter(|s| s.histograms_enabled())
                .map(|_| Instant::now());
            while let Some(front) = self.pending.front() {
                if front.assigned_offset > quorum_off {
                    break;
                }
                let ack = self.pending.pop_front().unwrap();
                if let (Some(stats), Some(now)) = (latency_stats, record_now) {
                    stats.record(
                        EnLatencyPhase::PrimaryAppendQuorum,
                        ack.stream_id,
                        ack.epoch,
                        now.saturating_duration_since(ack.created_at),
                    );
                    if let Some(rx_at) = ack.received_at {
                        stats.record(
                            EnLatencyPhase::PrimaryAppendE2e,
                            ack.stream_id,
                            ack.epoch,
                            now.saturating_duration_since(rx_at),
                        );
                    }
                }
                let base_offset = ack.override_base_offset.unwrap_or_else(|| {
                    ack.assigned_offset
                        .saturating_sub(ack.offset_span.saturating_sub(1) as u64)
                });
                let frame = if ack.entry_count > 0 {
                    Frame::new(
                        VariableHeader::AppendBatchAck {
                            request_id: ack.request_id,
                            stream_id: ack.stream_id,
                            epoch: ack.epoch,
                            extent_id: ack.extent_id,
                            base_offset: Offset(base_offset),
                            entry_count: ack.entry_count,
                            offset_span: ack.offset_span,
                            timestamp_ms: ack.timestamp_ms,
                            timestamp_type: ack.timestamp_type,
                            trim_offset: ack.trim_offset,
                        },
                        None,
                    )
                } else {
                    Frame::new(
                        VariableHeader::AppendAck {
                            request_id: ack.request_id,
                            stream_id: ack.stream_id,
                            epoch: ack.epoch,
                            extent_id: ack.extent_id,
                            offset: Offset(base_offset),
                            offset_span: ack.offset_span,
                            timestamp_ms: ack.timestamp_ms,
                            trim_offset: ack.trim_offset,
                        },
                        None,
                    )
                };
                if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
                    ack.response_tx.try_send(frame)
                {
                    log::warn!(
                        "response channel full for stream={} extent={} request_id={}, dropping deferred AppendAck",
                        ack.stream_id,
                        ack.extent_id,
                        ack.request_id,
                    );
                }
            }
        }

        // Timeout sweep: only check clock when unresolved PendingAcks remain.
        if !self.pending.is_empty() {
            let now = Instant::now();
            while let Some(front) = self.pending.front() {
                if now.saturating_duration_since(front.created_at) > self.replication_timeout {
                    let ack = self.pending.pop_front().unwrap();
                    warn!(
                        "PendingAck expired after replication timeout: request_id={}, stream_id={}, extent_id={}, offset={}",
                        ack.request_id, ack.stream_id, ack.extent_id, ack.assigned_offset,
                    );
                    let frame = Frame::append_ack_error(
                        ack.request_id,
                        ack.stream_id,
                        ack.epoch,
                        ack.extent_id,
                        ErrorCode::ReplicationTimeout,
                        "replication timeout",
                    );
                    let _ = ack.response_tx.try_send(frame);
                    max_expired_offset = Some(
                        max_expired_offset
                            .map_or(ack.assigned_offset, |prev| prev.max(ack.assigned_offset)),
                    );
                    expired += 1;
                } else {
                    break;
                }
            }
        }
        (expired, max_expired_offset)
    }

    #[inline]
    pub(super) fn drain_seal_barriers_into(
        &mut self,
        quorum_offset: Option<u64>,
        ready: &mut SmallVec<[PendingSealBarrier; 2]>,
    ) {
        while let Some(front) = self.pending_seals.front() {
            if !is_seal_barrier_satisfied_at(quorum_offset, front) {
                break;
            }
            ready.push(self.pending_seals.pop_front().unwrap());
        }
    }
}

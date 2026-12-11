use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, Offset, StorageClass, StreamRecord};
use log::error;
use rpc::frame::Frame;

use super::pipeline::StreamWriterState;
use super::{PrimaryTimestampLookup, ReplicateBatchResult, Stream, StreamView};
use crate::downstream::{DownstreamSendError, DownstreamSender};
use crate::extent::{AppendResult, ExtentWriter};

/// Outcome of a single-entry Secondary replication applied under single-writer ownership.
pub(crate) struct SecondarySingleResult {
    pub checksum_status: Option<bool>,
    pub last_offset: Option<Offset>,
}

/// Gate outcome for Secondary replication operations validated inside the single-writer pipeline.
pub(crate) enum SecondaryGate<T> {
    /// Target epoch has already been fenced — caller silently drops the frame.
    Sealed,
    /// Role/epoch mismatch or unknown/stale extent — caller quarantines the stream for `epoch`.
    Mismatch,
    /// Valid Secondary target — operation executed with exclusive single-writer ownership.
    Applied(T),
}

impl Stream {
    // ── Single-writer hot-path methods (zero Mutex, zero RwLock) ───────

    #[inline]
    pub(crate) fn try_append_active_with_state(
        &self,
        state: &mut StreamWriterState,
        payload: &[u8],
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<(AppendResult, ExtentId), StorageError> {
        let writer = state.active_writer_mut().ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: no active extent", self.id),
            }
            .build()
        })?;
        let id = writer.id;
        let result = writer.append_entry(payload, offset_span, timestamp_ms)?;
        Ok((result, id))
    }

    #[inline]
    pub(crate) fn with_extent_writer_as_secondary_with_state<F, R>(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        f: F,
    ) -> SecondaryGate<Option<R>>
    where
        F: FnOnce(&mut ExtentWriter) -> R,
    {
        let view = self.view();
        if view.is_epoch_sealed(expected_epoch) {
            return SecondaryGate::Sealed;
        }
        if view.secondary_replica_at(expected_epoch).is_none() {
            return SecondaryGate::Mismatch;
        }
        match state.find_writer_mut(extent_id) {
            Some(w) if w.epoch != expected_epoch => SecondaryGate::Mismatch,
            Some(w) => SecondaryGate::Applied(Some(f(w))),
            None => SecondaryGate::Applied(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replicate_as_secondary_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: &[u8],
    ) -> Result<SecondaryGate<SecondarySingleResult>, StorageError> {
        let view = self.view();
        if view.is_epoch_sealed(expected_epoch) {
            return Ok(SecondaryGate::Sealed);
        }
        if view.secondary_replica_at(expected_epoch).is_none() {
            return Ok(SecondaryGate::Mismatch);
        }
        let Some(writer) = state.find_writer_mut(extent_id) else {
            return Ok(SecondaryGate::Mismatch);
        };
        if writer.epoch != expected_epoch {
            return Ok(SecondaryGate::Mismatch);
        }
        let _res = writer.replicate_entry(offset, byte_pos, offset_span, timestamp_ms, payload)?;
        self.raise_timestamp_floor(timestamp_ms);
        let checksum_status = writer.try_verify_checksum();
        let last_offset = writer.last_offset();
        Ok(SecondaryGate::Applied(SecondarySingleResult {
            checksum_status,
            last_offset,
        }))
    }

    pub(crate) fn replicate_batch_as_secondary_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<SecondaryGate<ReplicateBatchResult>, StorageError> {
        let view = self.view();
        if view.is_epoch_sealed(expected_epoch) {
            return Ok(SecondaryGate::Sealed);
        }
        if view.secondary_replica_at(expected_epoch).is_none() {
            return Ok(SecondaryGate::Mismatch);
        }
        let Some(writer) = state.find_writer_mut(extent_id) else {
            return Ok(SecondaryGate::Mismatch);
        };
        if writer.epoch != expected_epoch {
            return Ok(SecondaryGate::Mismatch);
        }
        let (entry_count, offset_span, total_bytes, max_ts) = writer.replicate_batch(entries)?;
        self.raise_timestamp_floor(max_ts);
        let checksum_status = writer.try_verify_checksum();
        let last_offset = writer.last_offset();
        Ok(SecondaryGate::Applied(ReplicateBatchResult {
            entry_count,
            offset_span,
            total_bytes,
            checksum_status,
            last_offset,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replicate_raw_batch_as_secondary_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        start_offset: Offset,
        start_byte_pos: u64,
        entry_count: u32,
        expected_offset_span: u32,
        raw_entries: &[u8],
    ) -> Result<SecondaryGate<ReplicateBatchResult>, StorageError> {
        let view = self.view();
        if view.is_epoch_sealed(expected_epoch) {
            return Ok(SecondaryGate::Sealed);
        }
        if view.secondary_replica_at(expected_epoch).is_none() {
            return Ok(SecondaryGate::Mismatch);
        }
        let Some(writer) = state.find_writer_mut(extent_id) else {
            return Ok(SecondaryGate::Mismatch);
        };
        if writer.epoch != expected_epoch {
            return Ok(SecondaryGate::Mismatch);
        }
        let (entry_count, offset_span, total_bytes, max_ts) = writer.replicate_raw_batch(
            start_offset,
            start_byte_pos,
            entry_count,
            expected_offset_span,
            raw_entries,
        )?;
        self.raise_timestamp_floor(max_ts);
        let checksum_status = writer.try_verify_checksum();
        let last_offset = writer.last_offset();
        Ok(SecondaryGate::Applied(ReplicateBatchResult {
            entry_count,
            offset_span,
            total_bytes,
            checksum_status,
            last_offset,
        }))
    }

    // ── Standalone test wrappers ───────────────────────────────────────

    pub fn append(
        &self,
        extent_id: ExtentId,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        let ts = self.next_timestamp_ms();
        self.with_standalone_state(|state| {
            let writer = state.find_writer_mut(extent_id).ok_or_else(|| {
                InternalSnafu {
                    message: format!("stream {}: extent {} not found", self.id, extent_id),
                }
                .build()
            })?;
            writer.append_entry(payload.as_ref(), 1, ts)
        })
    }

    #[cfg(test)]
    pub fn append_with_timestamp(
        &self,
        extent_id: ExtentId,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        self.raise_timestamp_floor(timestamp_ms);
        self.with_standalone_state(|state| {
            let writer = state.find_writer_mut(extent_id).ok_or_else(|| {
                InternalSnafu {
                    message: format!("stream {}: extent {} not found", self.id, extent_id),
                }
                .build()
            })?;
            writer.append_entry(payload.as_ref(), 1, timestamp_ms)
        })
    }

    pub fn try_append_active(
        &self,
        payload: &[u8],
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<(AppendResult, ExtentId), StorageError> {
        self.with_standalone_state(|state| {
            self.try_append_active_with_state(state, payload, offset_span, timestamp_ms)
        })
    }

    pub fn with_extent_writer<F, R>(&self, extent_id: ExtentId, f: F) -> Option<R>
    where
        F: FnOnce(&mut ExtentWriter) -> R,
    {
        self.with_standalone_state(|state| state.find_writer_mut(extent_id).map(f))
    }

    pub fn replicate(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: &[u8],
    ) -> Result<AppendResult, StorageError> {
        self.with_standalone_state(|state| {
            let writer = state.find_writer_mut(extent_id).ok_or_else(|| {
                error!("Stream: {}, Extent: {} is not found", self.id, extent_id);
                InternalSnafu {
                    message: format!("stream {}: extent {} not found", self.id, extent_id),
                }
                .build()
            })?;
            let res =
                writer.replicate_entry(offset, byte_pos, offset_span, timestamp_ms, payload)?;
            self.raise_timestamp_floor(timestamp_ms);
            Ok(res)
        })
    }

    pub fn replicate_batch(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<Option<ReplicateBatchResult>, StorageError> {
        self.with_standalone_state(|state| {
            let Some(writer) = state.find_writer_mut(extent_id) else {
                return Ok(None);
            };
            if writer.epoch != expected_epoch {
                return Ok(None);
            }
            let (entry_count, offset_span, total_bytes, max_ts) =
                writer.replicate_batch(entries)?;
            self.raise_timestamp_floor(max_ts);
            let checksum_status = writer.try_verify_checksum();
            let last_offset = writer.last_offset();
            Ok(Some(ReplicateBatchResult {
                entry_count,
                offset_span,
                total_bytes,
                checksum_status,
                last_offset,
            }))
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn replicate_raw_batch(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        start_offset: Offset,
        start_byte_pos: u64,
        entry_count: u32,
        expected_offset_span: u32,
        raw_entries: &[u8],
    ) -> Result<Option<ReplicateBatchResult>, StorageError> {
        self.with_standalone_state(|state| {
            let Some(writer) = state.find_writer_mut(extent_id) else {
                return Ok(None);
            };
            if writer.epoch != expected_epoch {
                return Ok(None);
            }
            let (entry_count, offset_span, total_bytes, max_ts) = writer.replicate_raw_batch(
                start_offset,
                start_byte_pos,
                entry_count,
                expected_offset_span,
                raw_entries,
            )?;
            self.raise_timestamp_floor(max_ts);
            let checksum_status = writer.try_verify_checksum();
            let last_offset = writer.last_offset();
            Ok(Some(ReplicateBatchResult {
                entry_count,
                offset_span,
                total_bytes,
                checksum_status,
                last_offset,
            }))
        })
    }

    // ── Lock-free downstream forwarding (zero RwLock) ──────────────────

    pub(super) fn build_init_forward_from_view(
        &self,
        view: &StreamView,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
    ) -> Option<Frame> {
        let ext = view.find_extent(extent_id)?;
        if !ext.take_init_forward() {
            return None;
        }
        Some(Frame::new(
            rpc::frame::VariableHeader::ForwardInitExtent {
                stream_id: self.id,
                extent_id,
                epoch: epoch.unwrap_or(ext.epoch),
                start_offset: ext.start_offset,
                extent_capacity: ext.capacity(),
                cache_extents: view.max_extents as u16,
                min_extent_capacity: view.min_extent_capacity,
                max_extent_capacity: view.max_extent_capacity,
                extent_growth_factor: view.growth_factor,
                storage_class: view.storage_class,
                timestamp_type: view.timestamp_type,
                enable_extent_pool: view.enable_extent_pool,
            },
            None,
        ))
    }

    fn log_downstream_full(&self, label: &str) {
        const DROP_LOG_INTERVAL_MS: u64 = 1_000;
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let prev_ms = self.last_drop_log_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev_ms) >= DROP_LOG_INTERVAL_MS
            && self
                .last_drop_log_ms
                .compare_exchange(prev_ms, now_ms, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
        {
            let suppressed = self.suppressed_drop_logs.swap(0, Ordering::Relaxed);
            if suppressed > 0 {
                log::error!(
                    "downstream channel full for stream={}, dropping {label} ({suppressed} similar drops suppressed; secondary will quarantine until epoch seal)",
                    self.id,
                );
            } else {
                log::error!(
                    "downstream channel full for stream={}, dropping {label} (secondary will quarantine until epoch seal)",
                    self.id,
                );
            }
        } else {
            self.suppressed_drop_logs.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn send_frame_to_all(&self, txs: &[DownstreamSender], frame: Frame, label: &str) {
        let n = txs.len();
        if n == 0 {
            return;
        }
        for tx in &txs[..n - 1] {
            if let Err(DownstreamSendError::Full) = tx.try_send(frame.clone()) {
                self.log_downstream_full(label);
            }
        }
        if let Err(DownstreamSendError::Full) = txs[n - 1].try_send(frame) {
            self.log_downstream_full(label);
        }
    }

    /// Push a single replication event using an already-loaded [`StreamView`].
    #[inline]
    pub(crate) fn send_forward_with_init_view(
        &self,
        view: &StreamView,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
        event: Frame,
    ) {
        if view.downstream_txs.is_empty() {
            return;
        }
        if let Some(init) = self.build_init_forward_from_view(view, extent_id, epoch) {
            self.send_frame_to_all(&view.downstream_txs, init, "ForwardInitExtent");
        }
        self.send_frame_to_all(&view.downstream_txs, event, "forward frame");
    }

    /// Push a single replication event by loading [`StreamView`] (lock-free).
    pub(crate) fn send_forward_with_init(
        &self,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
        event: Frame,
    ) {
        let view = self.view.load();
        self.send_forward_with_init_view(&view, extent_id, epoch, event);
    }

    /// Push a batch of replication frames using an already-loaded [`StreamView`].
    #[inline]
    pub(crate) fn send_forward_batch_with_init_view(
        &self,
        view: &StreamView,
        extent_id: ExtentId,
        epoch: Epoch,
        frames: impl IntoIterator<Item = Frame>,
    ) {
        if view.downstream_txs.is_empty() {
            return;
        }
        if let Some(init) = self.build_init_forward_from_view(view, extent_id, Some(epoch)) {
            self.send_frame_to_all(&view.downstream_txs, init, "ForwardInitExtent");
        }
        for frame in frames {
            self.send_frame_to_all(&view.downstream_txs, frame, "forward frame");
        }
    }

    // ── Lock-free read & timestamp lookup paths (zero RwLock) ──────────

    pub fn read_wire_slice(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: usize,
    ) -> Result<(Offset, u32, u64, Bytes), StorageError> {
        if max_entries == 0 {
            return Ok((offset, 0, 0, Bytes::new()));
        }
        let view = self.view.load();
        let extent = view.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        extent.read_wire_slice_from_offset(self.id, offset, max_entries, max_offset, max_bytes)
    }

    pub fn read_records(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }
        let view = self.view.load();
        let extent = view.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;

        if extent.is_corrupt() {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} failed CRC32 verification (corrupt)",
                    self.id, extent_id
                ),
            }
            .build());
        }

        let end_offset = extent.next_offset().0;
        if let Some(sealed_end) = extent.sealed_limit_end_offset()
            && offset.0 >= extent.start_offset.0
            && offset.0 < sealed_end
            && offset.0 >= end_offset
        {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} replica incomplete at offset {} (local_end={}, sealed_end={})",
                    self.id, extent_id, offset.0, end_offset, sealed_end
                ),
            }
            .build());
        }
        if offset.0 < extent.start_offset.0 || offset.0 >= end_offset {
            return Ok(Vec::new());
        }

        let (base_offset, byte_pos) = extent.lookup_entry_floor(offset).ok_or_else(|| {
            InternalSnafu {
                message: format!("index lookup failed for offset {}", offset.0),
            }
            .build()
        })?;
        extent.read_records(byte_pos, base_offset, 0, max_entries)
    }

    pub fn lookup_timestamp_primary(
        &self,
        epoch: Epoch,
        standalone: bool,
        req_min_offset: u64,
        target_ts: u64,
    ) -> PrimaryTimestampLookup {
        let view = self.view.load();
        let local_max = view.max_end_offset().0;
        let epoch_start = view
            .extents
            .iter()
            .find(|e| e.epoch == epoch)
            .map(|e| e.start_offset.0)
            .unwrap_or(view.evicted.latest_evicted_end_offset);

        let quorum_end = if standalone {
            local_max
        } else {
            self.ack_queue
                .get()
                .and_then(|aq| aq.committed_end_offset(epoch))
                .map(|q| q.min(local_max))
                .unwrap_or_else(|| epoch_start.min(local_max))
        };

        let effective_trim = view.trim_offset.max(req_min_offset);

        if view.storage_class == StorageClass::S3
            && view.evicted.has_evicted_history
            && view.evicted.latest_evicted_end_offset > effective_trim
            && target_ts <= view.evicted.evicted_max_timestamp_ms
        {
            return PrimaryTimestampLookup::NeedSmFallback;
        }

        for ext in &view.extents {
            if ext.is_corrupt() {
                continue;
            }
            if ext.start_offset.0 >= quorum_end {
                break;
            }
            if ext.readable_end_offset().0 <= effective_trim {
                continue;
            }
            if let Some((offset, matched_ts)) =
                ext.lookup_timestamp_in_range(effective_trim, quorum_end, target_ts)
            {
                return PrimaryTimestampLookup::Resolved {
                    offset,
                    matched_timestamp_ms: Some(matched_ts),
                };
            }
        }

        PrimaryTimestampLookup::Resolved {
            offset: Offset(quorum_end.max(effective_trim)),
            matched_timestamp_ms: None,
        }
    }

    pub fn lookup_timestamp_extent(
        &self,
        extent_id: ExtentId,
        min_offset: u64,
        max_offset: u64,
        target_ts: u64,
    ) -> Result<Option<(Offset, u64)>, StorageError> {
        let view = self.view.load();
        let extent = view.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        if extent.is_corrupt() {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} failed CRC32 verification (corrupt)",
                    self.id, extent_id
                ),
            }
            .build());
        }
        let local_end = extent.readable_end_offset().0;
        let expected_end = if max_offset > 0 {
            max_offset
        } else {
            extent.sealed_limit_end_offset().unwrap_or(local_end)
        };
        if extent.is_immutable() && local_end < expected_end {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} replica incomplete (local_end={}, expected_end={})",
                    self.id, extent_id, local_end, expected_end
                ),
            }
            .build());
        }
        let upper = if max_offset > 0 { max_offset } else { u64::MAX };
        Ok(extent.lookup_timestamp_in_range(min_offset, upper, target_ts))
    }

    pub fn read(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
    ) -> Result<Vec<Bytes>, StorageError> {
        Ok(self
            .read_records(extent_id, offset, max_entries)?
            .into_iter()
            .map(|r| r.payload)
            .collect())
    }
}

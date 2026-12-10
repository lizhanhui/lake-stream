use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, Offset, StorageClass, StreamRecord};
use log::error;
use rpc::frame::Frame;

use super::{PrimaryTimestampLookup, ReplicateBatchResult, Stream, StreamInner};
use crate::downstream::{DownstreamSendError, DownstreamSender};
use crate::extent::{AppendResult, ExtentWriter};

/// Outcome of a single-entry Secondary replication applied under `Stream::writers.lock()`.
pub(crate) struct SecondarySingleResult {
    pub checksum_status: Option<bool>,
    pub last_offset: Option<Offset>,
}

/// Gate outcome for Secondary replication operations validated inside `Stream::writers.lock()`.
pub(crate) enum SecondaryGate<T> {
    /// Target epoch has already been fenced — caller silently drops the frame.
    Sealed,
    /// Role/epoch mismatch or unknown/stale extent — caller quarantines the stream for `epoch`.
    Mismatch,
    /// Valid Secondary target — operation executed under `writers.lock()`.
    Applied(T),
}

impl Stream {
    // ── Exclusive writer methods (lock ONLY `self.writers`, never `self.inner`) ──

    /// Append a message to the specified extent. Returns the assigned
    /// offset and byte position within the extent arena.
    ///
    /// Locks only `self.writers` — lock-free readers on `self.inner.read()` are never blocked.
    pub fn append(
        &self,
        extent_id: ExtentId,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        let ts = self.next_timestamp_ms();
        let mut writers = self.writers.lock();
        let writer = writers.find_mut(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        writer.append_entry(payload.as_ref(), 1, ts)
    }

    /// Append a message to the specified extent with an explicit `timestamp_ms` (tests).
    #[cfg(test)]
    pub fn append_with_timestamp(
        &self,
        extent_id: ExtentId,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        self.raise_timestamp_floor(timestamp_ms);
        let mut writers = self.writers.lock();
        let writer = writers.find_mut(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        writer.append_entry(payload.as_ref(), 1, timestamp_ms)
    }

    /// Append to the active extent (single-writer, called by stream-level leader)
    /// with the resolved `timestamp_ms` (`LogAppendTime` or `CreateTime`) and `offset_span`.
    ///
    /// Returns `Ok((result, extent_id))` on success, or `Err(ExtentFull)` when the
    /// caller should seal + create + retry.
    pub fn try_append_active(
        &self,
        payload: &[u8],
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<(AppendResult, ExtentId), StorageError> {
        let mut writers = self.writers.lock();
        let writer = writers.active_mut().ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: no active extent", self.id),
            }
            .build()
        })?;
        let id = writer.id;
        let result = writer.append_entry(payload, offset_span, timestamp_ms)?;
        Ok((result, id))
    }

    /// Execute a closure against the current active [`ExtentWriter`] under a single
    /// `self.writers.lock()` (never touching `self.inner`).
    ///
    /// Used by `handle_append_batch_inner` and `do_append_raw_batch_and_respond` to
    /// amortize writer access across an entire drained batch with zero reader contention.
    pub fn with_mutable_extent<F, R>(&self, f: F) -> Result<R, StorageError>
    where
        F: FnOnce(&mut ExtentWriter) -> R,
    {
        let mut writers = self.writers.lock();
        let writer = writers.active_mut().ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: no active extent", self.id),
            }
            .build()
        })?;
        Ok(f(writer))
    }

    /// Execute a closure against the [`ExtentWriter`] for `extent_id` only when
    /// this stream is an active, unfenced Secondary at `expected_epoch`, validated
    /// inside `self.writers.lock()` (strictly serialized against `SealPrepare` /
    /// `SealCommit` / `RegisterExtent` with zero node-wide locking).
    pub(crate) fn with_extent_writer_as_secondary<F, R>(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        f: F,
    ) -> SecondaryGate<Option<R>>
    where
        F: FnOnce(&mut ExtentWriter) -> R,
    {
        let mut writers = self.writers.lock();
        let role = self.role_state();
        if role.is_epoch_sealed(expected_epoch) {
            return SecondaryGate::Sealed;
        }
        if role.secondary_replica_at(expected_epoch).is_none() {
            return SecondaryGate::Mismatch;
        }
        match writers.find_mut(extent_id) {
            Some(w) if w.epoch != expected_epoch => SecondaryGate::Mismatch,
            Some(w) => SecondaryGate::Applied(Some(f(w))),
            None => SecondaryGate::Applied(None),
        }
    }

    /// Replicate a single `Forward` entry under `self.writers.lock()` with atomic
    /// Secondary role & epoch-fence verification.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replicate_as_secondary(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: &[u8],
    ) -> Result<SecondaryGate<SecondarySingleResult>, StorageError> {
        let mut writers = self.writers.lock();
        let role = self.role_state();
        if role.is_epoch_sealed(expected_epoch) {
            return Ok(SecondaryGate::Sealed);
        }
        if role.secondary_replica_at(expected_epoch).is_none() {
            return Ok(SecondaryGate::Mismatch);
        }
        let Some(writer) = writers.find_mut(extent_id) else {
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

    /// Replicate a batch of contiguous `Forward` entries under `self.writers.lock()`
    /// with atomic Secondary role & epoch-fence verification.
    pub(crate) fn replicate_batch_as_secondary(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<SecondaryGate<ReplicateBatchResult>, StorageError> {
        let mut writers = self.writers.lock();
        let role = self.role_state();
        if role.is_epoch_sealed(expected_epoch) {
            return Ok(SecondaryGate::Sealed);
        }
        if role.secondary_replica_at(expected_epoch).is_none() {
            return Ok(SecondaryGate::Mismatch);
        }
        let Some(writer) = writers.find_mut(extent_id) else {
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

    /// Replicate a contiguous `ForwardBatch` payload under `self.writers.lock()`
    /// with atomic Secondary role & epoch-fence verification.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replicate_raw_batch_as_secondary(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        start_offset: Offset,
        start_byte_pos: u64,
        entry_count: u32,
        expected_offset_span: u32,
        raw_entries: &[u8],
    ) -> Result<SecondaryGate<ReplicateBatchResult>, StorageError> {
        let mut writers = self.writers.lock();
        let role = self.role_state();
        if role.is_epoch_sealed(expected_epoch) {
            return Ok(SecondaryGate::Sealed);
        }
        if role.secondary_replica_at(expected_epoch).is_none() {
            return Ok(SecondaryGate::Mismatch);
        }
        let Some(writer) = writers.find_mut(extent_id) else {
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

    /// Synchronize with any in-flight Secondary writer holding `self.writers.lock()`
    /// after fencing `sealed_epoch` (ensures all prior Secondary forwards have finished
    /// before `SealPrepare` / `SealCommit` inspects extent bounds or triggers S3 flush).
    #[inline]
    pub(crate) fn barrier_writers(&self) {
        let _writers = self.writers.lock();
    }

    /// Execute a closure against the [`ExtentWriter`] for `extent_id` (used for
    /// Secondary checksum verification without acquiring `self.inner`).
    pub fn with_extent_writer<F, R>(&self, extent_id: ExtentId, f: F) -> Option<R>
    where
        F: FnOnce(&mut ExtentWriter) -> R,
    {
        let mut writers = self.writers.lock();
        writers.find_mut(extent_id).map(f)
    }

    /// Replicate a batch of contiguous `Forward` entries targeting the same
    /// `(extent_id, epoch)` under a single `self.writers.lock()` (no `self.inner` lock).
    pub fn replicate_batch(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<Option<ReplicateBatchResult>, StorageError> {
        let mut writers = self.writers.lock();
        let Some(writer) = writers.find_mut(extent_id) else {
            return Ok(None);
        };
        if writer.epoch != expected_epoch {
            return Ok(None);
        }
        let (entry_count, offset_span, total_bytes, max_ts) = writer.replicate_batch(entries)?;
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
    }

    /// Replicate a contiguous `ForwardBatch` payload targeting `(extent_id, expected_epoch)`
    /// under a single `self.writers.lock()` (no `self.inner` lock).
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
        let mut writers = self.writers.lock();
        let Some(writer) = writers.find_mut(extent_id) else {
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
    }

    /// Build the one-shot `ForwardInitExtent` frame for `extent_id` while already
    /// holding `self.inner.read()`. Never re-acquires `self.inner`.
    pub(super) fn build_init_forward_locked(
        &self,
        inner: &StreamInner,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
    ) -> Option<Frame> {
        let ext = inner.find_extent(extent_id)?;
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
                cache_extents: inner.max_extents as u16,
                min_extent_capacity: inner.min_extent_capacity,
                max_extent_capacity: inner.max_extent_capacity,
                extent_growth_factor: inner.growth_factor,
                storage_class: inner.storage_class,
                timestamp_type: self.timestamp_type(),
                enable_extent_pool: inner.enable_extent_pool,
            },
            None,
        ))
    }

    /// Rate-limited `ERROR` log for dropped downstream replication frames (at most
    /// once per second per stream) so a lagging secondary cannot flood disk I/O.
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

    /// Push `frame` to every secondary channel in `txs` (cloning for all but the last).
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

    /// Push a single replication event to all secondary channels under a single
    /// `stream.inner.read()` lock, prepending the one-shot `ForwardInitExtent`
    /// if needed. Returns immediately with no allocation when there are no secondaries.
    pub(crate) fn send_forward_with_init(
        &self,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
        event: Frame,
    ) {
        let inner = self.inner.read();
        if inner.downstream_txs.is_empty() {
            return;
        }

        if let Some(init) = self.build_init_forward_locked(&inner, extent_id, epoch) {
            self.send_frame_to_all(&inner.downstream_txs, init, "ForwardInitExtent");
        }
        self.send_frame_to_all(&inner.downstream_txs, event, "forward frame");
    }

    /// Push a batch of `Forward` frames for a single `(extent_id, epoch)` to all
    /// secondary channels under a single `stream.inner.read()` lock, prepending
    /// the one-shot `ForwardInitExtent` if needed.
    pub(crate) fn send_forward_batch_with_init(
        &self,
        extent_id: ExtentId,
        epoch: Epoch,
        frames: impl IntoIterator<Item = Frame>,
    ) {
        let inner = self.inner.read();
        if inner.downstream_txs.is_empty() {
            return;
        }

        // Prepend ForwardInitExtent once if this extent hasn't been initialized yet.
        if let Some(init) = self.build_init_forward_locked(&inner, extent_id, Some(epoch)) {
            self.send_frame_to_all(&inner.downstream_txs, init, "ForwardInitExtent");
        }

        for frame in frames {
            self.send_frame_to_all(&inner.downstream_txs, frame, "forward frame");
        }
    }

    /// Replicate an entry at the exact position assigned by the primary.
    pub fn replicate(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: &[u8],
    ) -> Result<AppendResult, StorageError> {
        let mut writers = self.writers.lock();
        let writer = writers.find_mut(extent_id).ok_or_else(|| {
            error!("Stream: {}, Extent: {} is not found", self.id, extent_id);
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        let res = writer.replicate_entry(offset, byte_pos, offset_span, timestamp_ms, payload)?;
        self.raise_timestamp_floor(timestamp_ms);
        Ok(res)
    }

    /// Zero-copy wire-formatted read slice for `handle_read`: returns
    /// `(base_offset, emitted_entry_count, payload_bytes, wire_bytes)` where `base_offset`
    /// is floor-aligned to the containing entry and `wire_bytes` is a direct zero-copy
    /// slice of the extent's `ArenaBuffer`
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`).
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
        let extent = {
            let inner = self.inner.read();
            inner.find_extent(extent_id).cloned().ok_or_else(|| {
                InternalSnafu {
                    message: format!("stream {}: extent {} not found", self.id, extent_id),
                }
                .build()
            })?
        };
        extent.read_wire_slice_from_offset(self.id, offset, max_entries, max_offset, max_bytes)
    }

    /// Read up to `max_entries` entries (floor-aligned to the entry containing `offset`)
    /// within the specified extent.
    pub fn read_records(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }
        let extent = {
            let inner = self.inner.read();
            inner.find_extent(extent_id).cloned().ok_or_else(|| {
                InternalSnafu {
                    message: format!("stream {}: extent {} not found", self.id, extent_id),
                }
                .build()
            })?
        };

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

    /// Primary stream-level timestamp lookup fast path (used by MQTT `SUBSCRIBE`
    /// and hot/idle queries without hitting Stream Manager or S3).
    ///
    /// Bounds visibility to `[max(trim_offset, req_min_offset), quorum_end)` (`CARBON-001`)
    /// and returns `NeedSmFallback` only when `StorageClass::S3` has **untrimmed**
    /// evicted or prior-epoch history (`latest_evicted_end_offset > effective_trim`)
    /// with `target_ts <= evicted_max_timestamp_ms`.
    pub fn lookup_timestamp_primary(
        &self,
        epoch: Epoch,
        standalone: bool,
        req_min_offset: u64,
        target_ts: u64,
    ) -> PrimaryTimestampLookup {
        let inner = self.inner.read();
        let local_max = inner.max_end_offset().0;
        let epoch_start = inner
            .extents
            .iter()
            .find(|e| e.epoch == epoch)
            .map(|e| e.start_offset.0)
            .unwrap_or(inner.latest_evicted_end_offset);

        let quorum_end = if standalone {
            local_max
        } else {
            self.ack_queue
                .get()
                .and_then(|aq| aq.committed_end_offset(epoch))
                .map(|q| q.min(local_max))
                .unwrap_or_else(|| epoch_start.min(local_max))
        };

        let effective_trim = inner.trim_offset.max(req_min_offset);

        if inner.storage_class == StorageClass::S3
            && inner.has_evicted_history
            && inner.latest_evicted_end_offset > effective_trim
            && target_ts <= inner.evicted_max_timestamp_ms
        {
            return PrimaryTimestampLookup::NeedSmFallback;
        }

        for ext in &inner.extents {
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

    /// Extent-scoped in-memory timestamp lookup bounded by `[min_offset, max_offset)`.
    /// Returns `Err` if the extent is absent from RAM, corrupt, or incomplete so the
    /// caller can fall back to stateless S3 cold lookup or peer failover.
    pub fn lookup_timestamp_extent(
        &self,
        extent_id: ExtentId,
        min_offset: u64,
        max_offset: u64,
        target_ts: u64,
    ) -> Result<Option<(Offset, u64)>, StorageError> {
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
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

    /// Read `count` messages starting from the given logical `offset` within
    /// the specified extent.
    ///
    /// The server resolves `offset -> byte_pos` internally via the extent's internal index,
    /// so callers only need to provide the logical offset. This keeps byte_pos
    /// as an internal implementation detail invisible to clients.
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

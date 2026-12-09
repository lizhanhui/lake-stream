use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::config::DEFAULT_MAX_EXTENT_CAPACITY;
use common::errors::StorageError;
use common::types::{Epoch, ExtentId, Offset, StreamId};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{ExtentNodeStore, ReplicaInfo};
use crate::extent::AppendResult;
use crate::stream::Stream;

impl ExtentNodeStore {
    /// Extract `(extent_id, optional_epoch)` from a replication frame that
    /// may require a preceding one-shot `ForwardInitExtent`.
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

    /// Send the one-shot init before the first replication event for an extent.
    /// Both frames use the same per-secondary FIFO channels under a single
    /// `stream.inner.read()` acquisition (no nested lock acquisitions, avoiding
    /// writer-preference deadlocks against concurrent `stream.inner.write()`
    /// callers such as standby pre-allocation or eviction).
    pub(crate) fn send_forward_with_init(&self, stream: &Stream, event: Frame) {
        if let Some((extent_id, epoch)) = Self::init_forward_target(&event) {
            stream.send_forward_with_init(extent_id, epoch, event);
        } else {
            stream.send_forward(event);
        }
    }

    /// Handle ForwardInitExtent (0x05, flag=0x01) — within-epoch autonomous rollover
    /// notification sent from Primary to already-registered Secondaries.
    ///
    /// Initial epoch membership is established eagerly by Stream Manager via
    /// `RegisterExtent`. Consequently, `ForwardInitExtent` NEVER creates a stream
    /// or initializes a new epoch; it strictly advances an existing Secondary from
    /// `extent_id - 1` to `extent_id` within the exact same `epoch`.
    pub(crate) fn handle_forward_init_extent(&self, frame: Frame) {
        let (
            stream_id,
            extent_id,
            epoch,
            start_offset,
            extent_capacity,
            _cache_extents,
            _min_extent_capacity,
            _max_extent_capacity,
            _extent_growth_factor,
            _storage_class,
            timestamp_type,
            _enable_extent_pool,
        ) = match &frame.variable_header {
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                extent_capacity,
                cache_extents,
                min_extent_capacity,
                max_extent_capacity,
                extent_growth_factor,
                storage_class,
                timestamp_type,
                enable_extent_pool,
            } => (
                *stream_id,
                *extent_id,
                *epoch,
                *start_offset,
                *extent_capacity,
                *cache_extents,
                *min_extent_capacity,
                *max_extent_capacity,
                *extent_growth_factor,
                *storage_class,
                *timestamp_type,
                *enable_extent_pool,
            ),
            _ => return,
        };

        // Validate extent_capacity before entering allocation to prevent UB on
        // zero-capacity layouts or oversized allocations (#7).
        if !(common::config::MIN_EXTENT_CAPACITY_FLOOR..=DEFAULT_MAX_EXTENT_CAPACITY)
            .contains(&extent_capacity)
        {
            warn!(
                "invalid ForwardInitExtent extent_capacity={extent_capacity} for stream={}, extent={}, epoch={} — quarantining",
                stream_id, extent_id, epoch,
            );
            let _transition = self.role_transition.write().unwrap();
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }

        let _transition = self.role_transition.write().unwrap();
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
        let Some(existing) = self.replicas.pin().get(&stream_id).map(Arc::clone) else {
            warn!(
                "ignoring ForwardInitExtent for unregistered stream={}, extent={}, epoch={} — quarantining",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        };

        // A stale init must never demote a newer assignment, and a current Primary
        // ignores same-epoch init from a peer.
        if existing.epoch.0 > epoch.0 || (existing.is_primary() && existing.epoch == epoch) {
            warn!(
                "ignoring stale/conflicting ForwardInitExtent: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            return;
        }
        // New epochs must be established eagerly via RegisterExtent, never via ForwardInitExtent.
        if existing.epoch.0 < epoch.0 {
            warn!(
                "ignoring ForwardInitExtent for unregistered epoch: stream={}, extent={}, epoch={} (local epoch={}) — quarantining",
                stream_id, extent_id, epoch, existing.epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }
        if existing.extent_id == extent_id {
            // Exact duplicate delivery is idempotent.
            return;
        }
        if existing.extent_id.0 > extent_id.0 {
            return;
        }

        let prev_eid = existing.extent_id;
        let contiguous = self
            .streams
            .pin()
            .get(&stream_id)
            .is_some_and(|stream| stream.max_offset() == start_offset);
        if extent_id.0 != prev_eid.0.saturating_add(1) || !contiguous {
            warn!(
                "ForwardInitExtent successor mismatch; quarantining stream={}, extent={}, prev={}, start_offset={}, epoch={}",
                stream_id, extent_id, prev_eid, start_offset, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }

        if self
            .streams
            .pin()
            .get(&stream_id)
            .and_then(|stream| stream.with_extent(extent_id, |extent| extent.epoch != epoch))
            .unwrap_or(false)
        {
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }

        // Seal the predecessor extent on autonomous same-epoch transitions so at
        // most one extent remains Active per stream and any already-received
        // ForwardChecksum can verify immediately.
        if let Some(stream) = self.streams.pin().get(&stream_id) {
            stream.set_timestamp_type(timestamp_type);
            let mut crc_mismatch = false;
            stream.with_extent_writer(prev_eid, |ext| {
                if !ext.is_immutable() {
                    ext.seal(Some(start_offset.0));
                }
                match ext.try_verify_checksum() {
                    Some(true) => {
                        info!(
                            "CRC32 checksum verified (on successor init): stream={}, extent={}",
                            stream_id, prev_eid,
                        );
                    }
                    Some(false) => {
                        error!(
                            "CRC32 checksum mismatch (on successor init) — marking extent corrupt and quarantining: stream={}, extent={}",
                            stream_id, prev_eid,
                        );
                        ext.mark_corrupt();
                        crc_mismatch = true;
                    }
                    None => {}
                }
            });
            if crc_mismatch {
                self.quarantine_forwarding(stream_id, epoch);
                return;
            }
        } else {
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }

        if !self.try_register_extent(stream_id, extent_id, start_offset, epoch, extent_capacity) {
            warn!(
                "ForwardInitExtent rejected: memory budget exceeded for stream={}, extent={}, epoch={}, capacity={}",
                stream_id, extent_id, epoch, extent_capacity,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }

        self.replicas.pin().insert(
            stream_id,
            Arc::new(ReplicaInfo {
                stream_id,
                extent_id,
                epoch,
                role: existing.role,
                replication_factor: existing.replication_factor,
                replica_addrs: Vec::new(),
            }),
        );

        info!(
            "ForwardInitExtent (rollover): stream={}, prev={}, extent={}, start_offset={}, capacity={}",
            stream_id, prev_eid, extent_id, start_offset, extent_capacity,
        );
    }

    /// Register an extent on a stream if it doesn't already exist, enforcing the
    /// node's atomic [`ArenaBudget`]. Returns `false` if memory budget was exceeded.
    fn try_register_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) -> bool {
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return false;
        };
        match stream.try_register_extent_if_absent(extent_id, start_offset, epoch, extent_capacity)
        {
            Ok(Some(existing)) => {
                if existing != start_offset {
                    warn!(
                        "ForwardInitExtent start_offset mismatch: stream={}, extent={}, existing={}, from_primary={} — keeping existing",
                        stream_id, extent_id, existing.0, start_offset.0,
                    );
                }
                true
            }
            Ok(None) => true,
            Err(_) => false,
        }
    }

    /// Handle Forward (0x0B, flag=0x00) — per-record primary→secondary replication.
    ///
    /// The Forward frame carries (stream_id, extent_id, epoch, offset, byte_pos)
    /// so the secondary writes each record at the exact same arena position as
    /// the primary. The stream/extent must already exist (created by a prior
    /// ForwardInitExtent or RegisterExtent).
    ///
    /// Returns a cumulative Watermark with the contiguous committed offset,
    /// or None if the forward cannot be processed (bad frame, unknown stream, etc.).
    pub(crate) fn handle_forward(&self, frame: Frame) -> Option<Frame> {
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
        let _transition = self.role_transition.read().unwrap();

        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        // Forward is accepted only by an explicit Secondary assignment for the
        // same epoch. Missing/lost ForwardInitExtent therefore fails closed.
        let replica = self.replicas.pin().get(&stream_id).map(Arc::clone);
        if !replica
            .as_ref()
            .is_some_and(|replica| !replica.is_primary() && replica.epoch == epoch)
        {
            warn!(
                "Forward rejected for role/epoch mismatch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return None;
        }

        let streams = self.streams.pin();
        let stream = match streams.get(&stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "Forward for unknown stream {}, extent {} — missing ForwardInitExtent?",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            }
        };

        if stream.epoch() != epoch
            || !stream
                .with_extent(extent_id, |extent| extent.epoch == epoch)
                .unwrap_or(false)
        {
            warn!(
                "Forward rejected for unknown/stale extent: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return None;
        }

        let replicate_result = stream.replicate(
            extent_id,
            offset,
            byte_pos,
            offset_span,
            timestamp_ms,
            frame.payload.clone().unwrap_or_default(),
        );
        if replicate_result.is_ok() && sequence.is_enabled() {
            stream.record_producer_committed(
                sequence,
                offset.0,
                offset_span,
                timestamp_ms,
                crate::producer_state::unix_now_ms(),
                self.producer_id_expiration_ms,
            );
        }

        self.finish_forward(
            stream,
            stream_id,
            extent_id,
            epoch,
            replicate_result,
            &frame,
        )
    }

    /// Shared tail of handle_forward: process replicate result, update metrics, return watermark.
    pub(crate) fn finish_forward(
        &self,
        stream: &Stream,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        replicate_result: Result<AppendResult, StorageError>,
        frame: &Frame,
    ) -> Option<Frame> {
        match replicate_result {
            Ok(_r) => {}
            Err(e) => {
                warn!(
                    "Forward replicate failed for stream={}, extent={}: {}",
                    stream_id, extent_id, e,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            }
        };

        // Update metrics counters.
        let payload_len = frame.payload.as_ref().map_or(0, |p| p.len()) as u64;
        self.append_count.fetch_add(1, Ordering::Relaxed);
        self.bytes_written.fetch_add(payload_len, Ordering::Relaxed);
        self.metrics
            .secondary_appends_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .secondary_append_bytes_total
            .fetch_add(payload_len, Ordering::Relaxed);

        // Check if deferred CRC32 verification can now complete.
        // Also read the contiguous watermark for the response.
        let mut crc_mismatch = false;
        let watermark = stream.with_extent_writer(extent_id, |extent| {
            match extent.try_verify_checksum() {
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
                    extent.mark_corrupt();
                    crc_mismatch = true;
                }
                None => {} // not ready yet
            }
            extent.last_offset()
        })??;
        if crc_mismatch {
            self.quarantine_forwarding(stream_id, epoch);
            return None;
        }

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

    /// Handle a batch of `Forward` frames targeting the same `(stream_id, extent_id, epoch)`.
    ///
    /// Amortizes role/quarantine/stream lookups, `stream.inner.read()`, and
    /// `extent.replication_lock` from N acquisitions down to 1, and emits a single
    /// cumulative `Watermark` frame for the entire batch.
    pub(crate) fn handle_forward_batch(&self, frames: &[Frame]) -> Option<Frame> {
        if frames.is_empty() {
            return None;
        }
        if frames.len() == 1 {
            return self.handle_forward(frames[0].clone());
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

        let _transition = self.role_transition.read().unwrap();

        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        let replica = self.replicas.pin().get(&stream_id).map(Arc::clone);
        if !replica
            .as_ref()
            .is_some_and(|replica| !replica.is_primary() && replica.epoch == epoch)
        {
            warn!(
                "Forward batch rejected for role/epoch mismatch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return None;
        }

        let streams = self.streams.pin();
        let stream = match streams.get(&stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "Forward batch for unknown stream {}, extent {} — missing ForwardInitExtent?",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            }
        };

        if stream.epoch() != epoch {
            warn!(
                "Forward batch rejected for stale stream epoch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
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

        match stream.replicate_batch(extent_id, epoch, &records) {
            Ok(Some(res)) => {
                if !seqs.is_empty() {
                    let now_ms = crate::producer_state::unix_now_ms();
                    for (seq, off, span, ts) in seqs {
                        stream.record_producer_committed(
                            seq,
                            off,
                            span,
                            ts,
                            now_ms,
                            self.producer_id_expiration_ms,
                        );
                    }
                }
                self.append_count
                    .fetch_add(res.entry_count as u64, Ordering::Relaxed);
                self.bytes_written
                    .fetch_add(res.total_bytes, Ordering::Relaxed);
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
            Ok(None) => {
                warn!(
                    "Forward batch rejected for unknown/stale extent: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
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

    /// Handle `ForwardBatch` — contiguous zero-copy arena slice replication from Primary.
    ///
    /// Performs a single `memcpy` + single SIMD CRC32 update under one `stream.inner.read()`
    /// and one `extent.replication_lock`, returning a single cumulative `Watermark`.
    pub(crate) fn handle_forward_batch_frame(&self, frame: Frame) -> Option<Frame> {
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
                sequences.clone(),
            ),
            _ => return None,
        };

        let _transition = self.role_transition.read().unwrap();

        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return None;
        }

        let replica = self.replicas.pin().get(&stream_id).map(Arc::clone);
        if !replica
            .as_ref()
            .is_some_and(|replica| !replica.is_primary() && replica.epoch == epoch)
        {
            warn!(
                "ForwardBatch rejected for role/epoch mismatch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return None;
        }

        let streams = self.streams.pin();
        let stream = match streams.get(&stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "ForwardBatch for unknown stream {}, extent {} — missing ForwardInitExtent?",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return None;
            }
        };

        if stream.epoch() != epoch {
            warn!(
                "ForwardBatch rejected for stale stream epoch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return None;
        }

        let raw_entries = frame.payload.as_deref().unwrap_or(&[]);
        match stream.replicate_raw_batch(
            extent_id,
            epoch,
            start_offset,
            start_byte_pos,
            entry_count,
            expected_offset_span,
            raw_entries,
        ) {
            Ok(Some(res)) => {
                if !sequences.is_empty() {
                    // `raw_entries` already carries Primary's finalized entry timestamps in its
                    // 16-byte headers, so `TimestampType::CreateTime` reads each entry's exact ts.
                    stream.record_producer_batch_committed(
                        &sequences,
                        start_offset.0,
                        raw_entries,
                        entry_count,
                        common::types::TimestampType::CreateTime,
                        0,
                        crate::producer_state::unix_now_ms(),
                        self.producer_id_expiration_ms,
                    );
                }
                self.append_count
                    .fetch_add(res.entry_count as u64, Ordering::Relaxed);
                self.bytes_written
                    .fetch_add(res.total_bytes, Ordering::Relaxed);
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
            Ok(None) => {
                warn!(
                    "ForwardBatch rejected for unknown/stale extent: stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                None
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

    /// Handle ForwardChecksum (0x0B, flag=0x02) — CRC32 verification for sealed extent.
    pub(crate) fn handle_forward_checksum(&self, frame: Frame) {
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
        let _transition = self.role_transition.read().unwrap();
        if self.is_epoch_sealed(stream_id, epoch) || self.forwarding_quarantined(stream_id, epoch) {
            return;
        }

        let replica = self.replicas.pin().get(&stream_id).map(Arc::clone);
        if !replica
            .as_ref()
            .is_some_and(|replica| !replica.is_primary() && replica.epoch == epoch)
        {
            warn!(
                "ForwardChecksum rejected for role/epoch mismatch: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }

        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "ForwardChecksum for unknown stream {}, extent {}",
                    stream_id, extent_id,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return;
            }
        };

        if stream.epoch() != epoch {
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }
        match stream.with_extent(extent_id, |extent| extent.epoch == epoch) {
            Some(true) => {}
            Some(false) => {
                // Extent exists locally under a different epoch — quarantine.
                self.quarantine_forwarding(stream_id, epoch);
                return;
            }
            None => {
                // CARBON-012: Extent was already legitimately evicted (e.g., fast
                // ForwardFlushed or Memory cache_extents eviction) — ignore without
                // falsely quarantining a healthy Secondary.
                warn!(
                    "ForwardChecksum for already-evicted/unknown extent {} on stream {} epoch {}; ignoring without quarantine",
                    extent_id, stream_id, epoch,
                );
                return;
            }
        }
        let mut crc_mismatch = false;
        let _ = stream.with_extent_writer(extent_id, |extent| {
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
        });
        if crc_mismatch {
            self.quarantine_forwarding(stream_id, epoch);
        }
    }

    /// Handle ForwardFlushed (0x05, flag=0x03) — extent flushed to S3 notification.
    /// Returns `ForwardFlushedAck` (idempotent even if extent was already evicted).
    pub(crate) fn handle_forward_flushed(&self, frame: Frame) -> Frame {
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

        let ack = Frame::new(
            VariableHeader::ForwardFlushedAck {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        );

        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "ForwardFlushed for unknown stream {}, extent {}",
                    stream_id, extent_id,
                );
                return ack;
            }
        };

        match stream.mark_extent_flushed(extent_id, Some(epoch)) {
            Some(true) => {
                info!(
                    "ForwardFlushed: stream={}, extent={} — marked flushed and evicted excess extents",
                    stream_id, extent_id,
                );
                // If this Primary previously hit S3 backpressure on ExtentFull,
                // evicting the flushed extent may have cleared backpressure —
                // resume autonomously within the same epoch.
                drop(guard);
                self.try_resume_deferred_successor(stream_id);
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
        ack
    }
}

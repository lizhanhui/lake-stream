use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::config::{
    DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY, DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::errors::StorageError;
use common::types::{Epoch, ExtentId, ExtentPolicy, Offset, StreamId};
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

    /// Handle ForwardInitExtent (0x0B, flag=0x01) — init-extent notification.
    ///
    /// Ensures the stream exists (creating it if needed), then registers the
    /// extent with the primary's actual capacity and adaptive config.
    /// Fire-and-forget: no response.
    pub(crate) fn handle_forward_init_extent(&self, frame: Frame) {
        let (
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
            enable_extent_pool,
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

        // Normalize: 0 means use default; clamp bounds into valid range.
        let min_extent_capacity = if min_extent_capacity == 0 {
            DEFAULT_MIN_EXTENT_CAPACITY
        } else {
            min_extent_capacity.clamp(
                common::config::MIN_EXTENT_CAPACITY_FLOOR,
                DEFAULT_MAX_EXTENT_CAPACITY,
            )
        };
        let max_extent_capacity = if max_extent_capacity == 0 {
            DEFAULT_MAX_EXTENT_CAPACITY
        } else {
            max_extent_capacity.clamp(min_extent_capacity, DEFAULT_MAX_EXTENT_CAPACITY)
        };
        let extent_growth_factor = if extent_growth_factor == 0 {
            DEFAULT_EXTENT_GROWTH_FACTOR
        } else {
            extent_growth_factor
        };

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
        self.clear_older_forward_quarantine(stream_id, epoch);
        let existing = self.replicas.pin().get(&stream_id).map(Arc::clone);

        // A stale init must never demote a newer assignment. A current Primary
        // also ignores same-epoch init from a peer; the SM registration wins.
        if existing.as_ref().is_some_and(|replica| {
            replica.epoch.0 > epoch.0 || (replica.is_primary() && replica.epoch == epoch)
        }) {
            warn!(
                "ignoring stale/conflicting ForwardInitExtent: stream={}, extent={}, epoch={}",
                stream_id, extent_id, epoch,
            );
            return;
        }
        if existing.as_ref().is_some_and(|replica| {
            !replica.is_primary() && replica.epoch == epoch && replica.extent_id == extent_id
        }) {
            // Exact duplicate delivery is idempotent. The first init remains
            // authoritative for immutable extent metadata and stream policy.
            return;
        }
        if existing
            .as_ref()
            .is_some_and(|replica| replica.epoch == epoch && replica.extent_id.0 > extent_id.0)
        {
            return;
        }

        let mut prev_extent_to_seal: Option<ExtentId> = None;
        if let Some(replica) = existing
            .as_ref()
            .filter(|replica| !replica.is_primary() && replica.epoch == epoch)
        {
            let contiguous = self
                .streams
                .pin()
                .get(&stream_id)
                .is_some_and(|stream| stream.max_offset() == start_offset);
            if extent_id.0 != replica.extent_id.0.saturating_add(1) || !contiguous {
                warn!(
                    "ForwardInitExtent successor mismatch; quarantining stream={}, extent={}, epoch={}",
                    stream_id, extent_id, epoch,
                );
                self.quarantine_forwarding(stream_id, epoch);
                return;
            }
            prev_extent_to_seal = Some(replica.extent_id);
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

        // Publish Secondary authority before changing stream state. Appends that
        // race with this transition fail closed as NotPrimary.
        let replication_factor = existing
            .as_ref()
            .map_or(0, |replica| replica.replication_factor);
        self.replicas.pin().insert(
            stream_id,
            Arc::new(ReplicaInfo {
                stream_id,
                extent_id,
                epoch,
                role: 1,
                replication_factor,
                replica_addrs: Vec::new(),
            }),
        );

        let is_new = self.try_create_stream(
            stream_id,
            storage_class,
            &ExtentPolicy {
                cache: cache_extents,
                min_capacity: min_extent_capacity,
                max_capacity: max_extent_capacity,
                scale_factor: extent_growth_factor,
                enable_extent_pool,
            },
        );
        // Finding 10: Seal the predecessor extent on autonomous same-epoch
        // transitions so at most one extent remains Active per stream and any
        // already-received ForwardChecksum can verify immediately.
        if let Some(prev_eid) = prev_extent_to_seal
            && let Some(stream) = self.streams.pin().get(&stream_id)
        {
            let mut crc_mismatch = false;
            stream.with_extent(prev_eid, |ext| {
                if !ext.is_sealed() {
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
        }

        if !self.try_register_extent(stream_id, extent_id, start_offset, epoch, extent_capacity) {
            warn!(
                "ForwardInitExtent rejected: memory budget exceeded for stream={}, extent={}, epoch={}, capacity={}",
                stream_id, extent_id, epoch, extent_capacity,
            );
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }
        if let Some(stream) = self.streams.pin().get(&stream_id) {
            stream.set_epoch(epoch);
            stream.set_downstream_txs(Vec::new());
            stream.deactivate_ack_queue();
        }

        if is_new {
            info!(
                "ForwardInitExtent (new stream): stream={}, extent={}, start_offset={}, capacity={}, min={}, max={}, gf={}",
                stream_id,
                extent_id,
                start_offset,
                extent_capacity,
                min_extent_capacity,
                max_extent_capacity,
                extent_growth_factor,
            );
        } else {
            info!(
                "ForwardInitExtent: stream={}, extent={}, start_offset={}, capacity={}, min={}, max={}, gf={}",
                stream_id,
                extent_id,
                start_offset,
                extent_capacity,
                min_extent_capacity,
                max_extent_capacity,
                extent_growth_factor,
            );
        }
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
        let (stream_id, extent_id, epoch, offset, byte_pos) = match &frame.variable_header {
            VariableHeader::Forward {
                stream_id,
                extent_id,
                epoch,
                offset,
                byte_pos,
            } => (*stream_id, *extent_id, *epoch, *offset, *byte_pos),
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
            frame.payload.clone().unwrap_or_default(),
        );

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
        let watermark = stream.with_extent(extent_id, |extent| {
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

        let mut records: smallvec::SmallVec<[(Offset, u64, &[u8]); 32]> =
            smallvec::SmallVec::with_capacity(frames.len());
        for frame in frames {
            match &frame.variable_header {
                VariableHeader::Forward {
                    stream_id: s,
                    extent_id: e,
                    epoch: ep,
                    offset,
                    byte_pos,
                } if *s == stream_id && *e == extent_id && *ep == epoch => {
                    let payload = frame.payload.as_deref().unwrap_or(&[]);
                    records.push((*offset, *byte_pos, payload));
                }
                _ => {
                    self.quarantine_forwarding(stream_id, epoch);
                    return None;
                }
            }
        }

        match stream.replicate_batch(extent_id, epoch, &records) {
            Ok(Some(res)) => {
                self.append_count
                    .fetch_add(res.count as u64, Ordering::Relaxed);
                self.bytes_written
                    .fetch_add(res.total_bytes, Ordering::Relaxed);
                self.metrics
                    .secondary_appends_total
                    .fetch_add(res.count as u64, Ordering::Relaxed);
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
        let (stream_id, extent_id, epoch, start_offset, start_byte_pos, record_count) =
            match &frame.variable_header {
                VariableHeader::ForwardBatch {
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset,
                    start_byte_pos,
                    record_count,
                } => (
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *start_offset,
                    *start_byte_pos,
                    *record_count,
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

        let raw_records = frame.payload.as_deref().unwrap_or(&[]);
        match stream.replicate_raw_batch(
            extent_id,
            epoch,
            start_offset,
            start_byte_pos,
            record_count,
            raw_records,
        ) {
            Ok(Some(res)) => {
                self.append_count
                    .fetch_add(res.count as u64, Ordering::Relaxed);
                self.bytes_written
                    .fetch_add(res.total_bytes, Ordering::Relaxed);
                self.metrics
                    .secondary_appends_total
                    .fetch_add(res.count as u64, Ordering::Relaxed);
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
        if !stream
            .with_extent(extent_id, |extent| extent.epoch == epoch)
            .unwrap_or(false)
        {
            self.quarantine_forwarding(stream_id, epoch);
            return;
        }
        let mut crc_mismatch = false;
        let found = stream.with_extent(extent_id, |extent| {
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
        if found.is_none() {
            warn!(
                "ForwardChecksum for unknown extent {} on stream {}",
                extent_id, stream_id,
            );
        }
    }

    /// Handle ForwardFlushed (0x05, flag=0x03) — extent flushed to S3 notification.
    pub(crate) fn handle_forward_flushed(&self, frame: Frame) {
        let (stream_id, extent_id, epoch) = match &frame.variable_header {
            VariableHeader::ForwardFlushed {
                stream_id,
                extent_id,
                epoch,
            } => (*stream_id, *extent_id, *epoch),
            _ => return,
        };

        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                warn!(
                    "ForwardFlushed for unknown stream {}, extent {}",
                    stream_id, extent_id,
                );
                return;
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
    }
}

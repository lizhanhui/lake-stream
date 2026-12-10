use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, StreamId, TimestampType};
use fastant::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use crate::ack_queue::PendingAck;
use crate::producer_state::{BatchSequencePlan, unix_now_ms};
use crate::store::ExtentNodeStore;
use crate::store::types::ReplicaInfo;
use crate::stream::Stream;

impl ExtentNodeStore {
    /// Perform a contiguous `AppendBatch` write (universal 16-byte entry framing) into
    /// the active extent, forward a single zero-copy `ForwardBatch` to secondaries, and
    /// enqueue a single batch `PendingAck` (or send `AppendBatchAck` immediately for RF=1).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn do_append_raw_batch_and_respond(
        &self,
        stream: &Stream,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: &[EntrySequence],
        raw_payload: Bytes,
        response_tx: Option<Sender<Frame>>,
    ) -> (Option<Frame>, bool) {
        let _transition = self.role_transition.read();
        if stream.is_epoch_sealed(epoch) {
            let extent_id = stream
                .last_immutable_extent_at_epoch(epoch)
                .map(|(id, _, _, _, _)| id)
                .unwrap_or(ExtentId(0));
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                extent_id,
                ErrorCode::EpochSealed,
                "epoch is sealed",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }
        let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::NotPrimary,
                "this extent node is not the stream primary",
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        };
        self.do_append_raw_batch_and_respond_with_replica(
            stream,
            &replica,
            request_id,
            stream_id,
            epoch,
            entry_count,
            sequences,
            raw_payload,
            response_tx,
        )
    }

    /// Inner `AppendBatch` write when caller already holds `self.role_transition.read()`
    /// and validated `replica` via `primary_replica_at(stream_id, epoch)`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn do_append_raw_batch_and_respond_with_replica(
        &self,
        stream: &Stream,
        replica: &ReplicaInfo,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: &[EntrySequence],
        raw_payload: Bytes,
        response_tx: Option<Sender<Frame>>,
    ) -> (Option<Frame>, bool) {
        if entry_count == 0 {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InvalidRequest,
                "AppendBatch requires entry_count > 0",
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }
        if !sequences.is_empty() && sequences.len() != entry_count as usize {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InvalidRequest,
                &format!(
                    "AppendBatch sequences length ({}) != entry_count ({entry_count})",
                    sequences.len()
                ),
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }

        // Pre-validate batch framing and per-entry max_extent_capacity once before touching
        // the active extent so oversized entries fail immediately without triggering
        // unnecessary rollovers or non-atomic partial batch commits (CRB-003), while avoiding
        // duplicate header validation inside `append_entries_batch_prevalidated`.
        let max_cap = stream.max_extent_capacity();
        let (total_span, client_max_ts) = match crate::extent::Extent::validate_batch_entry_sizes(
            &raw_payload,
            entry_count,
            max_cap as usize,
        ) {
            Ok(v) => v,
            Err(e) => {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    e.wire_error_code(),
                    &e.to_string(),
                );
                if let Some(ref tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, false);
                }
                return (Some(err), false);
            }
        };

        let ts_type = stream.timestamp_type();
        let trim_offset = stream.trim_offset();
        let is_standalone = replica.is_standalone();
        let has_idempotent_seqs = !sequences.is_empty() && sequences.iter().any(|s| s.is_enabled());
        let now_ms = if has_idempotent_seqs {
            unix_now_ms()
        } else {
            0
        };

        // Atomic pre-validation of all idempotent entries in the batch before mutating extent/state.
        let mut eff_payload = raw_payload;
        let mut eff_entry_count = entry_count;
        let mut eff_total_span = total_span;
        let mut eff_client_max_ts = client_max_ts;
        let mut eff_sequences: &[EntrySequence] = sequences;
        let mut prefix_override: Option<(u64, u32, u64)> = None;

        if has_idempotent_seqs {
            let mut items: SmallVec<[(u32, EntrySequence); 16]> =
                SmallVec::with_capacity(entry_count as usize);
            let mut byte_offsets: SmallVec<[usize; 16]> =
                SmallVec::with_capacity(entry_count as usize);
            let mut entry_timestamps: SmallVec<[u64; 16]> =
                SmallVec::with_capacity(entry_count as usize);
            let mut pos = 0usize;
            for &seq in sequences {
                byte_offsets.push(pos);
                let (len, ts, span) = crate::extent::decode_entry_header(&eff_payload[pos..]);
                items.push((span, seq));
                entry_timestamps.push(ts);
                pos += crate::extent::ENTRY_HEADER_SIZE + len;
            }

            match stream.plan_producer_batch(&items, now_ms, self.producer_id_expiration_ms) {
                Err((code, msg)) => {
                    let err = Frame::append_ack_error_with_trim(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        code,
                        trim_offset,
                        &msg,
                    );
                    if let Some(ref tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, false);
                    }
                    return (Some(err), false);
                }
                Ok(BatchSequencePlan::AllDuplicate {
                    first_base_offset,
                    last_offset,
                    total_span: dup_span,
                    max_timestamp_ms,
                }) => {
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    let dup_extent_id = stream.mutable_extent_id().unwrap_or(replica.extent_id);
                    let already_quorum = is_standalone
                        || stream.quorum_committed_offset(epoch, false).0 > last_offset;
                    if already_quorum || response_tx.is_none() {
                        let ack = Frame::new(
                            VariableHeader::AppendBatchAck {
                                request_id,
                                stream_id,
                                epoch,
                                extent_id: dup_extent_id,
                                base_offset: Offset(first_base_offset),
                                entry_count,
                                offset_span: dup_span,
                                timestamp_ms: max_timestamp_ms,
                                timestamp_type: ts_type,
                                trim_offset,
                            },
                            None,
                        );
                        if let Some(ref tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return (None, false);
                        }
                        return (Some(ack), false);
                    }
                    if let Some(ref resp_tx) = response_tx {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
                        aq.enqueue(PendingAck {
                            request_id,
                            stream_id,
                            response_tx: resp_tx.clone(),
                            assigned_offset: last_offset,
                            override_base_offset: Some(first_base_offset),
                            entry_count,
                            offset_span: dup_span,
                            timestamp_ms: max_timestamp_ms,
                            timestamp_type: ts_type,
                            trim_offset,
                            extent_id: dup_extent_id,
                            epoch,
                            created_at: Instant::now(),
                        });
                        let mut inner = aq.lock_inner();
                        inner.receive_pending();
                        inner.drain_quorum();
                    }
                    return (None, false);
                }
                Ok(BatchSequencePlan::PrefixDuplicate {
                    skip_count,
                    first_base_offset,
                    prefix_span,
                    prefix_end_offset,
                    prefix_max_ts,
                }) => {
                    // IDP-004: Ensure the newly appended suffix will sit immediately adjacent to
                    // the duplicate prefix so AppendBatchAck's `[base_offset, base_offset+span)`
                    // never spans across another producer's interleaved records.
                    let current_tail = stream.max_offset().0;
                    if current_tail != prefix_end_offset {
                        let err = Frame::append_ack_error_with_trim(
                            request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::OutOfOrderSequence,
                            trim_offset,
                            &format!(
                                "non-contiguous prefix-duplicate AppendBatch: prefix ended at {prefix_end_offset}, stream tail at {current_tail}"
                            ),
                        );
                        if let Some(ref tx) = response_tx {
                            let _ = tx.try_send(err);
                            return (None, false);
                        }
                        return (Some(err), false);
                    }
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    let split_byte = byte_offsets[skip_count];
                    eff_payload = eff_payload.slice(split_byte..);
                    eff_sequences = &sequences[skip_count..];
                    eff_entry_count = entry_count - skip_count as u32;
                    eff_total_span = total_span - prefix_span;
                    eff_client_max_ts = entry_timestamps[skip_count..]
                        .iter()
                        .copied()
                        .max()
                        .unwrap_or(0);
                    prefix_override = Some((first_base_offset, prefix_span, prefix_max_ts));
                }
                Ok(BatchSequencePlan::AllNew) => {}
            }
        }

        let log_append_ts = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => 0,
        };
        let append_res = stream.with_mutable_extent(|ext| {
            let eid = ext.id;
            match ext.append_entries_batch_prevalidated(
                &eff_payload,
                eff_entry_count,
                eff_total_span,
                eff_client_max_ts,
                ts_type,
                log_append_ts,
            ) {
                Ok(res) => {
                    let arena_slice = if is_standalone {
                        None
                    } else {
                        Some(ext.committed_slice(res.byte_pos, res.end_byte_pos))
                    };
                    (eid, Ok((res, arena_slice)))
                }
                Err(e) => (eid, Err(e)),
            }
        });

        let (extent_id, batch_result, arena_slice) = match append_res {
            Ok((eid, Ok((res, slice)))) => (eid, res, slice),
            Ok((_, Err(StorageError::ExtentFull { .. }))) => return (None, true),
            Ok((_, Err(StorageError::ExtentImmutable { extent_id, .. }))) => {
                if stream.has_deferred_successor()
                    && self.try_resume_deferred_successor_on_stream(stream_id, stream)
                    && let Ok((eid, Ok((res, slice)))) = stream.with_mutable_extent(|ext| {
                        let eid = ext.id;
                        match ext.append_entries_batch_prevalidated(
                            &eff_payload,
                            eff_entry_count,
                            eff_total_span,
                            eff_client_max_ts,
                            ts_type,
                            log_append_ts,
                        ) {
                            Ok(res) => {
                                let arena_slice = if is_standalone {
                                    None
                                } else {
                                    Some(ext.committed_slice(res.byte_pos, res.end_byte_pos))
                                };
                                (eid, Ok((res, arena_slice)))
                            }
                            Err(e) => (eid, Err(e)),
                        }
                    })
                {
                    (eid, res, slice)
                } else {
                    let (err_code, err_msg) = self.classify_immutable_append_error(stream);
                    let err = Frame::append_ack_error(
                        request_id, stream_id, epoch, extent_id, err_code, err_msg,
                    );
                    if let Some(ref tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, false);
                    }
                    return (Some(err), false);
                }
            }
            Ok((_, Err(e))) | Err(e) => {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InternalError,
                    &e.to_string(),
                );
                if let Some(ref tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, false);
                }
                return (Some(err), false);
            }
        };

        stream.raise_timestamp_floor(batch_result.max_timestamp_ms);

        // Commit newly appended entries into ProducerStateTable ONLY AFTER extent write succeeds.
        if has_idempotent_seqs {
            stream.record_producer_batch_committed(
                eff_sequences,
                batch_result.base_offset.0,
                &eff_payload,
                eff_entry_count,
                ts_type,
                log_append_ts,
                now_ms,
                self.producer_id_expiration_ms,
            );
        }

        let payload_bytes = eff_payload
            .len()
            .saturating_sub(crate::extent::ENTRY_HEADER_SIZE * eff_entry_count as usize)
            as u64;
        self.metrics
            .primary_appends_total
            .fetch_add(eff_entry_count as u64, Ordering::Relaxed);
        self.metrics
            .primary_append_bytes_total
            .fetch_add(payload_bytes, Ordering::Relaxed);

        let base_offset = batch_result.base_offset;
        let last_offset = base_offset.0 + (batch_result.offset_span - 1) as u64;
        let (ack_base_offset, ack_offset_span, ack_timestamp_ms, override_base) =
            match prefix_override {
                Some((first_base, prefix_span, prefix_ts)) => (
                    Offset(first_base),
                    prefix_span.saturating_add(batch_result.offset_span),
                    prefix_ts.max(batch_result.max_timestamp_ms),
                    Some(first_base),
                ),
                None => (
                    base_offset,
                    batch_result.offset_span,
                    batch_result.max_timestamp_ms,
                    None,
                ),
            };

        if is_standalone {
            let ack = Frame::new(
                VariableHeader::AppendBatchAck {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id,
                    base_offset: ack_base_offset,
                    entry_count,
                    offset_span: ack_offset_span,
                    timestamp_ms: ack_timestamp_ms,
                    timestamp_type: ts_type,
                    trim_offset,
                },
                None,
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(ack);
                (None, false)
            } else {
                (Some(ack), false)
            }
        } else {
            if let Some(ref resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
                aq.enqueue(PendingAck {
                    request_id,
                    stream_id,
                    response_tx: resp_tx.clone(),
                    assigned_offset: last_offset,
                    override_base_offset: override_base,
                    entry_count,
                    offset_span: ack_offset_span,
                    timestamp_ms: ack_timestamp_ms,
                    timestamp_type: ts_type,
                    trim_offset,
                    extent_id,
                    epoch,
                    created_at: Instant::now(),
                });
            }

            let forward_batch = Frame::new(
                VariableHeader::ForwardBatch {
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset: base_offset,
                    start_byte_pos: batch_result.byte_pos,
                    entry_count: batch_result.entry_count,
                    offset_span: batch_result.offset_span,
                    sequences: if has_idempotent_seqs {
                        eff_sequences.to_vec()
                    } else {
                        Vec::new()
                    },
                },
                arena_slice,
            );
            stream.send_forward_batch_with_init(extent_id, epoch, std::iter::once(forward_batch));

            (None, false)
        }
    }
}

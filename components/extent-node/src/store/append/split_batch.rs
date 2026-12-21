use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, StreamId, TimestampType};
use quanta::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use super::AppendOutcome;
use crate::ack_queue::PendingAck;
use crate::metrics::EnLatencyPhase;
use crate::producer_state::{BatchSequencePlan, unix_now_ms};
use crate::store::ExtentNodeStore;
use crate::stream::{SealOutcome, SealReason, Stream, StreamWriterState};

impl ExtentNodeStore {
    /// Fallback when an `AppendBatch` payload exceeds a single fresh extent's capacity
    /// (e.g. small test extents): unpack universal 16-byte-framed entries and append
    /// them across extent rollovers under exclusive single-writer ownership while
    /// returning a single `AppendBatchAck`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn append_split_raw_batch(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: &[EntrySequence],
        raw_payload: &Bytes,
        response_tx: Option<&Sender<Frame>>,
        extra_seals: &mut SmallVec<[SealOutcome; 2]>,
        received_at: Option<Instant>,
    ) -> (Option<Frame>, AppendOutcome) {
        let mut entries: SmallVec<[(Bytes, u64, u32, EntrySequence); 32]> =
            SmallVec::with_capacity(entry_count as usize);
        let mut pos = 0usize;
        let mut total_offset_span = 0u32;
        for idx in 0..entry_count as usize {
            if pos + crate::extent::ENTRY_HEADER_SIZE > raw_payload.len() {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InvalidRequest,
                    "malformed AppendBatch payload",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
            let (len, ts, span) = crate::extent::decode_entry_header(&raw_payload[pos..]);
            if span == 0 {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InvalidRequest,
                    "invalid offset_span=0 in AppendBatch payload",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
            total_offset_span = match total_offset_span.checked_add(span) {
                Some(v) => v,
                None => {
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::InvalidRequest,
                        "AppendBatch offset_span overflow",
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
            };
            pos += crate::extent::ENTRY_HEADER_SIZE;
            if pos + len > raw_payload.len() {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InvalidRequest,
                    "truncated AppendBatch payload",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
            let seq = sequences.get(idx).copied().unwrap_or(EntrySequence::NONE);
            entries.push((raw_payload.slice(pos..pos + len), ts, span, seq));
            pos += len;
        }

        let view = stream.view_full();
        let ts_type = view.timestamp_type;
        let mut log_append_ts = None;
        let trim_offset = view.trim_offset;

        let has_idempotent_seqs = entries.iter().any(|(_, _, _, s)| s.is_enabled());
        let now_ms = if has_idempotent_seqs {
            unix_now_ms()
        } else {
            0
        };
        let mut base_offset: Option<Offset> = None;
        let mut max_ts = 0u64;
        let mut skip_count = 0usize;

        if has_idempotent_seqs {
            let items: SmallVec<[(u32, EntrySequence); 32]> =
                entries.iter().map(|(_, _, sp, sq)| (*sp, *sq)).collect();
            match stream.plan_producer_batch_with_state(
                state,
                &items,
                now_ms,
                self.producer_id_expiration_ms,
            ) {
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
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
                Ok(BatchSequencePlan::AllDuplicate {
                    first_base_offset,
                    last_offset,
                    total_span: dup_span,
                    max_timestamp_ms,
                }) => {
                    self.metrics.record_idempotent_duplicate();
                    let dup_extent_id = view.extents.last().map(|e| e.id).unwrap_or(ExtentId(0));
                    let replica = view.primary_replica_at(epoch);
                    let uses_journal = view.storage_class.uses_journal();
                    let standalone = replica.is_none_or(|r| r.is_standalone());
                    let already_quorum = (!uses_journal && standalone)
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
                        if let Some(rx_at) = received_at {
                            self.metrics.latency.record_standalone(
                                stream_id,
                                epoch,
                                rx_at.elapsed(),
                            );
                        }
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return (None, AppendOutcome::Completed);
                        }
                        return (Some(ack), AppendOutcome::Completed);
                    }
                    if let Some(resp_tx) = response_tx
                        && let Some(replica) = replica
                    {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
                        let now = Instant::now();
                        if let Some(rx_at) = received_at {
                            self.metrics.latency.record(
                                EnLatencyPhase::PrimaryAppendLocal,
                                stream_id,
                                epoch,
                                now.saturating_duration_since(rx_at),
                            );
                        }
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
                            created_at: now,
                            received_at,
                        });
                        aq.try_drain_quorum();
                    }
                    return (None, AppendOutcome::Completed);
                }
                Ok(BatchSequencePlan::PrefixDuplicate {
                    skip_count: sc,
                    first_base_offset,
                    prefix_end_offset,
                    prefix_max_ts,
                    ..
                }) => {
                    let current_tail = view.max_end_offset().0;
                    if current_tail != prefix_end_offset {
                        let err = Frame::append_ack_error_with_trim(
                            request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::OutOfOrderSequence,
                            trim_offset,
                            &format!(
                                "non-contiguous prefix-duplicate split AppendBatch: prefix ended at {prefix_end_offset}, stream tail at {current_tail}"
                            ),
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return (None, AppendOutcome::Completed);
                        }
                        return (Some(err), AppendOutcome::Completed);
                    }
                    self.metrics.record_idempotent_duplicate();
                    skip_count = sc;
                    base_offset = Some(Offset(first_base_offset));
                    max_ts = prefix_max_ts;
                }
                Ok(BatchSequencePlan::AllNew) => {}
            }
        }

        // No partial credit failure after a prefix has been accepted. Simulate
        // packing at the minimum successor capacity: larger tiers can only
        // reduce the number of checksum/init pairs required.
        let targets = view.downstream_txs.clone();
        let mut permits = crate::downstream::Fanout::default();
        if !targets.is_empty() {
            let active = view.extents.last().expect("split retry has a fresh extent");
            let mut free =
                (active.capacity() as usize).saturating_sub(active.bytes_written() as usize);
            let mut controls = usize::from(active.needs_init_forward());
            let mut bytes = 0;
            for (payload, ..) in &entries[skip_count..] {
                let framed = crate::extent::ENTRY_HEADER_SIZE + payload.len();
                if framed > free {
                    controls += 2;
                    free = (view.min_extent_capacity as usize).max(framed);
                }
                free -= framed;
                bytes += crate::downstream::charge(payload.len());
            }
            let frames = entries.len() - skip_count + controls;
            let total = bytes + controls * crate::downstream::charge(0);
            // Retrying cannot make an intrinsically oversized split fit. Only
            // one indivisible frame (+ init) qualifies for the idle exception.
            if targets.iter().any(|tx| !tx.can_fit_split(frames, total)) {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::PayloadTooLarge,
                    "split batch exceeds downstream shard capacity; reduce batch size",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
            match crate::downstream::Fanout::reserve(&targets, frames, total, false) {
                Ok(reserved) => permits = reserved,
                Err(_) => {
                    let err = Self::admission_error(stream, request_id, epoch);
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::DownstreamDenied);
                    }
                    return (Some(err), AppendOutcome::DownstreamDenied);
                }
            }
        }
        drop(view);
        let mut last_offset = Offset(0);
        let mut last_extent_id = ExtentId(0);

        for (rec, req_ts, span, seq) in entries.into_iter().skip(skip_count) {
            let mut retried_after_seal = false;
            loop {
                let cur_view = stream.view_full();
                let Some(replica) = cur_view.primary_replica_at(epoch).cloned() else {
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::NotPrimary,
                        "this extent node is not the stream primary",
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                };

                let entry_journal_res = if cur_view.storage_class.uses_journal() {
                    let raw_len = crate::extent::ENTRY_HEADER_SIZE + rec.len();
                    let seq_cnt = usize::from(seq.is_enabled());
                    let single_enc =
                        journal::JournalRecord::append_entries_encoded_len(raw_len, seq_cnt);
                    match self.reserve_journal_bytes(single_enc, single_enc) {
                        Ok(r) => Some(r),
                        Err((code, msg)) => {
                            let err = Frame::append_ack_error(
                                request_id,
                                stream_id,
                                epoch,
                                ExtentId(0),
                                code,
                                &msg,
                            );
                            if let Some(tx) = response_tx {
                                let _ = tx.try_send(err);
                                return (None, AppendOutcome::Completed);
                            }
                            return (Some(err), AppendOutcome::Completed);
                        }
                    }
                } else {
                    None
                };

                let effective_ts = match ts_type {
                    TimestampType::LogAppendTime => {
                        *log_append_ts.get_or_insert_with(|| stream.next_timestamp_ms())
                    }
                    TimestampType::CreateTime => req_ts,
                };
                match stream.try_append_active_with_state(state, rec.as_ref(), span, effective_ts) {
                    Ok((res, eid)) => {
                        if let Some(journal_res) = entry_journal_res {
                            let _ = stream.init_ack_queue(
                                epoch,
                                replica.required_secondary_acks(),
                                self.replication_timeout,
                            );
                            let mut j_recs = Vec::with_capacity(1);
                            let raw_entries = state
                                .active_writer_mut()
                                .map(|w| {
                                    let end_bp = res.byte_pos
                                        + crate::extent::ENTRY_HEADER_SIZE as u64
                                        + rec.len() as u64;
                                    w.committed_slice(res.byte_pos, end_bp)
                                })
                                .unwrap_or_default();
                            let entry_last_offset = res.offset.0 + (res.offset_span - 1) as u64;
                            j_recs.push(journal::JournalRecord::AppendEntries {
                                stream_id,
                                epoch,
                                extent_id: eid,
                                start_offset: res.offset.0,
                                max_offset: entry_last_offset,
                                start_byte_pos: res.byte_pos,
                                entry_count: 1,
                                offset_span: res.offset_span,
                                sequences: if seq.is_enabled() {
                                    vec![seq]
                                } else {
                                    Vec::new()
                                },
                                raw_entries,
                            });
                            if let Err((code, msg)) =
                                self.submit_journal_reserved(journal_res, j_recs)
                            {
                                let err = Frame::append_ack_error(
                                    request_id, stream_id, epoch, eid, code, &msg,
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                    return (None, AppendOutcome::Completed);
                                }
                                return (Some(err), AppendOutcome::Completed);
                            }
                        }
                        if ts_type == TimestampType::CreateTime {
                            stream.raise_timestamp_floor(res.timestamp_ms);
                        }
                        if seq.is_enabled() {
                            stream.record_producer_committed_with_state(
                                state,
                                seq,
                                res.offset.0,
                                res.offset_span,
                                res.timestamp_ms,
                                now_ms,
                                self.producer_id_expiration_ms,
                            );
                        }
                        max_ts = max_ts.max(res.timestamp_ms);
                        self.metrics.record_primary_append(1, rec.len() as u64);
                        if cur_view.has_secondaries() {
                            let fwd = Frame::new(
                                VariableHeader::Forward {
                                    stream_id,
                                    extent_id: eid,
                                    epoch,
                                    offset: res.offset,
                                    byte_pos: res.byte_pos,
                                    offset_span: res.offset_span,
                                    timestamp_ms: res.timestamp_ms,
                                    sequence: seq,
                                },
                                Some(rec.clone()),
                            );
                            stream.forward_reserved(&cur_view, eid, Some(epoch), fwd, &mut permits);
                        }
                        if base_offset.is_none() {
                            base_offset = Some(res.offset);
                        }
                        last_offset = Offset(res.offset.0 + (res.offset_span - 1) as u64);
                        last_extent_id = eid;
                        break;
                    }
                    Err(StorageError::ExtentFull { .. }) if !retried_after_seal => {
                        state.require_entry(rec.len());
                        let outcome = self.seal_with_permits(
                            stream,
                            state,
                            SealReason::ExtentFull,
                            &mut permits,
                        );
                        match outcome {
                            SealOutcome::RolledOver(_) => {
                                extra_seals.push(outcome);
                                retried_after_seal = true;
                            }
                            SealOutcome::SealedOnly {
                                sealed_extent_id, ..
                            } => {
                                extra_seals.push(outcome);
                                let (err_code, err_msg) = self.sealed_only_append_error();
                                let err = Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    sealed_extent_id,
                                    err_code,
                                    err_msg,
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                    return (None, AppendOutcome::Completed);
                                }
                                return (Some(err), AppendOutcome::Completed);
                            }
                            SealOutcome::DownstreamBusy => {
                                unreachable!("split holds checksum permits")
                            }
                            SealOutcome::Skipped => {
                                let err = Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ExtentId(0),
                                    ErrorCode::EpochSealed,
                                    "extent full: eviction blocked, seal required",
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                    return (None, AppendOutcome::Completed);
                                }
                                return (Some(err), AppendOutcome::Completed);
                            }
                        }
                    }
                    Err(e) => {
                        let (code, eid) = match &e {
                            StorageError::ExtentImmutable { extent_id, .. } => {
                                (ErrorCode::EpochSealed, *extent_id)
                            }
                            StorageError::NotPrimary { .. } => (ErrorCode::NotPrimary, ExtentId(0)),
                            StorageError::EpochStale { .. } => (ErrorCode::EpochStale, ExtentId(0)),
                            _ => (ErrorCode::InternalError, ExtentId(0)),
                        };
                        let err = Frame::append_ack_error(
                            request_id,
                            stream_id,
                            epoch,
                            eid,
                            code,
                            &e.to_string(),
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return (None, AppendOutcome::Completed);
                        }
                        return (Some(err), AppendOutcome::Completed);
                    }
                }
            }
        }

        let base_offset = base_offset.unwrap_or(Offset(0));
        let cur_view = stream.view();
        let Some(replica) = cur_view.primary_replica_at(epoch) else {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                last_extent_id,
                ErrorCode::NotPrimary,
                "this extent node is no longer the stream primary",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        };
        let uses_journal = cur_view.storage_class.uses_journal();
        let needs_ack_queue = !replica.is_standalone() || uses_journal;
        if !needs_ack_queue {
            let ack = Frame::new(
                VariableHeader::AppendBatchAck {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id: last_extent_id,
                    base_offset,
                    entry_count,
                    offset_span: total_offset_span,
                    timestamp_ms: max_ts,
                    timestamp_type: ts_type,
                    trim_offset,
                },
                None,
            );
            if let Some(rx_at) = received_at {
                self.metrics
                    .latency
                    .record_standalone(stream_id, epoch, rx_at.elapsed());
            }
            if let Some(tx) = response_tx {
                let _ = tx.try_send(ack);
                (None, AppendOutcome::Completed)
            } else {
                (Some(ack), AppendOutcome::Completed)
            }
        } else {
            if let Some(resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
                let now = Instant::now();
                if let Some(rx_at) = received_at {
                    self.metrics.latency.record(
                        EnLatencyPhase::PrimaryAppendLocal,
                        stream_id,
                        epoch,
                        now.saturating_duration_since(rx_at),
                    );
                }
                aq.enqueue(PendingAck {
                    request_id,
                    stream_id,
                    response_tx: resp_tx.clone(),
                    assigned_offset: last_offset.0,
                    override_base_offset: (skip_count > 0).then_some(base_offset.0),
                    entry_count,
                    offset_span: total_offset_span,
                    timestamp_ms: max_ts,
                    timestamp_type: ts_type,
                    trim_offset,
                    extent_id: last_extent_id,
                    epoch,
                    created_at: now,
                    received_at,
                });
                aq.try_drain_quorum();
            }
            (None, AppendOutcome::Completed)
        }
    }
}

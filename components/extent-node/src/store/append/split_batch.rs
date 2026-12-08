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
use crate::stream::{SealOutcome, SealReason};

impl ExtentNodeStore {
    /// Fallback when an `AppendBatch` payload exceeds a single fresh extent's capacity
    /// (e.g. small test extents): unpack universal 16-byte-framed entries and append
    /// them across extent rollovers while returning a single `AppendBatchAck`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn append_split_raw_batch(
        &self,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: &[EntrySequence],
        raw_payload: &Bytes,
        response_tx: Option<&Sender<Frame>>,
        extra_seals: &mut SmallVec<[SealOutcome; 2]>,
    ) -> Option<Frame> {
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
                    return None;
                }
                return Some(err);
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
                    return None;
                }
                return Some(err);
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
                        return None;
                    }
                    return Some(err);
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
                    return None;
                }
                return Some(err);
            }
            let seq = sequences.get(idx).copied().unwrap_or(EntrySequence::NONE);
            entries.push((raw_payload.slice(pos..pos + len), ts, span, seq));
            pos += len;
        }

        let (ts_type, log_append_ts, trim_offset) = {
            let guard = self.streams.pin();
            guard
                .get(&stream_id)
                .map(|s| {
                    let tt = s.timestamp_type();
                    let ts = match tt {
                        TimestampType::LogAppendTime => s.next_timestamp_ms(),
                        TimestampType::CreateTime => 0,
                    };
                    (tt, ts, s.trim_offset())
                })
                .unwrap_or((TimestampType::LogAppendTime, 0, 0))
        };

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
            let guard = self.streams.pin();
            let stream = guard.get(&stream_id)?;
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
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return None;
                    }
                    return Some(err);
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
                    let dup_extent_id = stream.mutable_extent_id().unwrap_or(ExtentId(0));
                    let standalone = self
                        .primary_replica_at(stream_id, epoch)
                        .is_none_or(|r| r.is_standalone());
                    let already_quorum =
                        standalone || stream.quorum_committed_offset(epoch, false).0 > last_offset;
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
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return None;
                        }
                        return Some(ack);
                    }
                    if let Some(resp_tx) = response_tx
                        && let Some(replica) = self.primary_replica_at(stream_id, epoch)
                    {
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
                    return None;
                }
                Ok(BatchSequencePlan::PrefixDuplicate {
                    skip_count: sc,
                    first_base_offset,
                    prefix_end_offset,
                    prefix_max_ts,
                    ..
                }) => {
                    // IDP-004: Reject non-contiguous prefix-duplicate split batch before writing.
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
                                "non-contiguous prefix-duplicate split AppendBatch: prefix ended at {prefix_end_offset}, stream tail at {current_tail}"
                            ),
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return None;
                        }
                        return Some(err);
                    }
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    skip_count = sc;
                    base_offset = Some(Offset(first_base_offset));
                    max_ts = prefix_max_ts;
                }
                Ok(BatchSequencePlan::AllNew) => {}
            }
        }

        let mut last_offset = Offset(0);
        let mut last_extent_id = ExtentId(0);

        for (rec, req_ts, span, seq) in entries.into_iter().skip(skip_count) {
            let mut retried_after_seal = false;
            loop {
                let step = {
                    let guard = self.streams.pin();
                    let stream = guard.get(&stream_id)?;
                    let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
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
                            return None;
                        }
                        return Some(err);
                    };
                    let effective_ts = match ts_type {
                        TimestampType::LogAppendTime => log_append_ts,
                        TimestampType::CreateTime => {
                            stream.raise_timestamp_floor(req_ts);
                            req_ts
                        }
                    };
                    let rec_for_fwd = rec.clone();
                    match stream.try_append_active(rec.clone(), span, effective_ts) {
                        Ok((res, eid)) => {
                            if seq.is_enabled() {
                                stream.record_producer_committed(
                                    seq,
                                    res.offset.0,
                                    res.offset_span,
                                    res.timestamp_ms,
                                    now_ms,
                                    self.producer_id_expiration_ms,
                                );
                            }
                            max_ts = max_ts.max(res.timestamp_ms);
                            self.append_count.fetch_add(1, Ordering::Relaxed);
                            self.bytes_written
                                .fetch_add(rec_for_fwd.len() as u64, Ordering::Relaxed);
                            self.metrics
                                .primary_appends_total
                                .fetch_add(1, Ordering::Relaxed);
                            self.metrics
                                .primary_append_bytes_total
                                .fetch_add(rec_for_fwd.len() as u64, Ordering::Relaxed);
                            if !replica.is_standalone() {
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
                                    Some(rec_for_fwd),
                                );
                                self.send_forward_with_init(stream, fwd);
                            }
                            Ok((res.offset, res.offset_span, eid))
                        }
                        Err(e) => Err(e),
                    }
                };

                match step {
                    Ok((off, sp, eid)) => {
                        if base_offset.is_none() {
                            base_offset = Some(off);
                        }
                        last_offset = Offset(off.0 + (sp - 1) as u64);
                        last_extent_id = eid;
                        break;
                    }
                    Err(StorageError::ExtentFull { .. }) if !retried_after_seal => {
                        let outcome = self.seal_and_create(stream_id, SealReason::ExtentFull);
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
                                    return None;
                                }
                                return Some(err);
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
                                    return None;
                                }
                                return Some(err);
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
                            return None;
                        }
                        return Some(err);
                    }
                }
            }
        }

        let base_offset = base_offset.unwrap_or(Offset(0));
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::UnknownStream,
                "stream not found",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return None;
            }
            return Some(err);
        };
        let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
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
                return None;
            }
            return Some(err);
        };
        if replica.is_standalone() {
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
            if let Some(tx) = response_tx {
                let _ = tx.try_send(ack);
                None
            } else {
                Some(ack)
            }
        } else {
            if let Some(resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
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
                    created_at: Instant::now(),
                });
                let mut inner = aq.lock_inner();
                inner.receive_pending();
                inner.drain_quorum();
            }
            None
        }
    }
}

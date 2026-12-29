use std::sync::Arc;

use common::config::{
    DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY, DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, Offset, ROLE_PRIMARY, StorageClass, TimestampType,
};
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;

use super::{ExtentNodeStore, ReplicaInfo, StreamOps};
use crate::producer_state::ProducerStateTable;
use crate::stream::{RegisterExtentSpec, Stream, StreamWriterState};

/// Parameters for executing `RegisterExtent` under exclusive single-writer ownership.
pub(super) struct RegisterExtentCmd<'a> {
    pub(super) request_id: u32,
    pub(super) extent_id: ExtentId,
    pub(super) role: u8,
    pub(super) start_offset: Offset,
    pub(super) epoch: Epoch,
    pub(super) replication_factor: u8,
    pub(super) storage_class: StorageClass,
    pub(super) timestamp_type: TimestampType,
    pub(super) policy: &'a ExtentPolicy,
    pub(super) replica_addrs: Vec<String>,
    pub(super) timestamp_floor_ms: u64,
    pub(super) trim_offset: u64,
    pub(super) writer_token: u64,
    pub(super) decoded_producer_state: Option<ProducerStateTable>,
}

impl ExtentNodeStore {
    /// Handle RegisterExtent from StreamManager: assign this ExtentNode a role in broadcast replication.
    pub(crate) async fn handle_register_extent(&self, frame: Frame) -> Frame {
        let init = match &frame.variable_header {
            VariableHeader::RegisterExtent {
                config,
                role,
                extent_id,
                ..
            } if *role == ROLE_PRIMARY && config.storage_class.uses_journal() => {
                Some((config.stream_id, config.epoch, *extent_id))
            }
            _ => None,
        };
        let reply = self.register_extent(frame).await;
        // No stream token, papaya guard or control lock crosses this wait.
        if let Some((sid, epoch, eid)) = init
            && !reply.is_error_response()
            && (!self.wait_init(sid, epoch, eid).await || self.is_epoch_sealed(sid, epoch))
        {
            return Frame::register_extent_ack_error(
                reply.request_id(),
                sid,
                eid,
                ErrorCode::EpochSealed,
                "journal initialization failed or epoch fenced",
            );
        }
        reply
    }

    async fn register_extent(&self, frame: Frame) -> Frame {
        let request_id = frame.request_id();
        let writer_token = frame.writer_token();
        let (
            extent_id,
            role,
            start_offset,
            config,
            replica_addrs,
            timestamp_floor_ms,
            trim_offset,
            producer_state,
        ) = match &frame.variable_header {
            VariableHeader::RegisterExtent {
                extent_id,
                role,
                start_offset,
                config,
                replica_addrs,
                timestamp_floor_ms,
                trim_offset,
                producer_state,
                ..
            } => (
                *extent_id,
                *role,
                *start_offset,
                *config,
                replica_addrs.clone(),
                *timestamp_floor_ms,
                *trim_offset,
                producer_state.clone(),
            ),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InvalidRequest,
                    "invalid RegisterExtent frame",
                    ExtentId(0),
                );
            }
        };

        let stream_id = config.stream_id;
        let epoch = config.epoch;
        let replication_factor = config.replication_factor;

        let min_capacity = if config.policy.min_capacity == 0 {
            DEFAULT_MIN_EXTENT_CAPACITY
        } else {
            config.policy.min_capacity
        };
        let max_capacity = if config.policy.max_capacity == 0 {
            DEFAULT_MAX_EXTENT_CAPACITY
        } else {
            config.policy.max_capacity
        };
        if min_capacity < common::config::MIN_EXTENT_CAPACITY_FLOOR
            || max_capacity > DEFAULT_MAX_EXTENT_CAPACITY
            || min_capacity > max_capacity
        {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InvalidRequest,
                &format!(
                    "invalid extent capacity bounds: min={min_capacity}, max={max_capacity} (must satisfy {} <= min <= max <= {})",
                    common::config::MIN_EXTENT_CAPACITY_FLOOR,
                    DEFAULT_MAX_EXTENT_CAPACITY,
                ),
                extent_id,
            );
        }
        let scale_factor = if config.policy.scale_factor == 0 {
            DEFAULT_EXTENT_GROWTH_FACTOR
        } else {
            config.policy.scale_factor
        };
        let policy = ExtentPolicy {
            cache: config.policy.cache,
            min_capacity,
            max_capacity,
            scale_factor,
            enable_extent_pool: config.policy.enable_extent_pool,
        };

        let decoded_producer_state =
            if let Some(bytes) = producer_state.as_deref().filter(|b| !b.is_empty()) {
                match ProducerStateTable::decode_snapshot(bytes) {
                    Ok(table) => Some(table),
                    Err(e) => {
                        return Frame::error_from_request(
                            &frame,
                            ErrorCode::InternalError,
                            &format!("corrupt producer_state snapshot on RegisterExtent: {e}"),
                            extent_id,
                        );
                    }
                }
            } else {
                None
            };

        let existing_stream = {
            let _control = self.control_lock.lock();
            if self.is_epoch_sealed(stream_id, epoch) {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::EpochStale,
                    "epoch has already been sealed",
                    extent_id,
                );
            }
            let streams = self.streams.pin();
            if let Some(stream) = streams.get(&stream_id) {
                Some(Arc::clone(stream))
            } else {
                let stream = Arc::new(Stream::with_budget(
                    stream_id,
                    Arc::clone(&self.arena_budget),
                ));
                stream.set_latency_stats(Arc::clone(&self.metrics.latency));
                if let Some(weak) = self.self_ref.get() {
                    stream.set_recovery_store(weak.clone());
                }
                let mut leader = stream
                    .try_acquire_leader(1)
                    .expect("fresh unpublished stream is always idle");
                let resp = leader.with_state_mut(|state| {
                    self.execute_register_extent_on_stream(
                        &stream,
                        state,
                        RegisterExtentCmd {
                            request_id,
                            extent_id,
                            role,
                            start_offset,
                            epoch,
                            replication_factor,
                            storage_class: config.storage_class,
                            timestamp_type: config.timestamp_type,
                            policy: &policy,
                            replica_addrs,
                            timestamp_floor_ms,
                            trim_offset,
                            writer_token,
                            decoded_producer_state,
                        },
                    )
                });
                let _ = leader.finish();
                if !resp.is_error_response() {
                    streams.insert(stream_id, stream);
                }
                return resp;
            }
        };

        let Some(stream) = existing_stream else {
            unreachable!()
        };
        stream.set_latency_stats(Arc::clone(&self.metrics.latency));
        match stream.try_acquire_leader(1) {
            Ok(mut guard) => {
                let result = guard.with_state_mut(|state| {
                    self.execute_register_extent_on_stream(
                        &stream,
                        state,
                        RegisterExtentCmd {
                            request_id,
                            extent_id,
                            role,
                            start_offset,
                            epoch,
                            replication_factor,
                            storage_class: config.storage_class,
                            timestamp_type: config.timestamp_type,
                            policy: &policy,
                            replica_addrs,
                            timestamp_floor_ms,
                            trim_offset,
                            writer_token,
                            decoded_producer_state,
                        },
                    )
                });
                if let Some(owned) = guard.finish() {
                    let seals = self.drain_follower_jobs_on_stream(owned);
                    for outcome in &seals {
                        self.dispatch_seal_outcome(stream.id, outcome);
                    }
                }
                result
            }
            Err(_) => {
                let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
                stream
                    .admin_tx()
                    .send(StreamOps::RegisterExtent {
                        request_id,
                        extent_id,
                        role,
                        start_offset,
                        epoch,
                        replication_factor,
                        storage_class: config.storage_class,
                        timestamp_type: config.timestamp_type,
                        policy,
                        replica_addrs,
                        timestamp_floor_ms,
                        trim_offset,
                        writer_token,
                        decoded_producer_state,
                        reply: reply_tx,
                    })
                    .expect("stream admin channel is unbounded and open");
                reply_rx.await.unwrap_or_else(|_| {
                    Frame::register_extent_ack_error(
                        request_id,
                        stream_id,
                        extent_id,
                        ErrorCode::InternalError,
                        "stream leader cancelled or panicked",
                    )
                })
            }
        }
    }

    /// Execute `RegisterExtent` on `stream` with exclusive single-writer ownership.
    pub(super) fn execute_register_extent_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        cmd: RegisterExtentCmd<'_>,
    ) -> Frame {
        let RegisterExtentCmd {
            request_id,
            extent_id,
            role,
            start_offset,
            epoch,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            replica_addrs,
            timestamp_floor_ms,
            trim_offset,
            writer_token,
            decoded_producer_state,
        } = cmd;
        let stream_id = stream.id;
        let err_frame = |code: ErrorCode, msg: &str| {
            Frame::register_extent_ack_error(request_id, stream_id, extent_id, code, msg)
        };

        if self.is_epoch_sealed(stream_id, epoch) || stream.is_epoch_sealed(epoch) {
            return err_frame(ErrorCode::EpochStale, "epoch has already been sealed");
        }
        if state.writer_token > 0 && (writer_token == 0 || writer_token < state.writer_token) {
            return err_frame(
                ErrorCode::WriterFenced,
                "stale or missing managed WAL writer_token on RegisterExtent",
            );
        }

        if role == ROLE_PRIMARY
            && storage_class.uses_journal()
            && (!self.has_journal() || self.is_journal_impaired())
        {
            return err_frame(
                ErrorCode::ResourceExhausted,
                "ExtentNode cannot host JournalS3 Primary: local journal unconfigured or impaired",
            );
        }

        let prev_view = stream.view();
        let existed_at_same_epoch = prev_view
            .replica
            .as_ref()
            .is_some_and(|existing| existing.epoch == epoch);
        if let Some(existing) = prev_view.replica.as_ref() {
            if existing.epoch.0 > epoch.0 {
                return err_frame(ErrorCode::EpochStale, "stale RegisterExtent epoch");
            }
            if existing.epoch == epoch
                && existing.extent_id.0 > extent_id.0
                && existing.role == role
            {
                return Frame::new(
                    VariableHeader::RegisterExtentAck {
                        request_id,
                        stream_id,
                        extent_id,
                    },
                    None,
                );
            }
        }
        let init = if storage_class.uses_journal()
            && role == ROLE_PRIMARY
            && !(prev_view.primary_replica_at(epoch).is_some()
                && prev_view.find_extent(extent_id).is_some())
        {
            match self.reserve_init(stream_id, epoch, extent_id) {
                Ok(ticket) => Some(ticket),
                Err((code, msg)) => return err_frame(code, &msg),
            }
        } else {
            None
        };
        drop(prev_view);

        // Registration runs under the stream owner. Hold a provisional charge until
        // allocation succeeds; failed registrations must not leak admission capacity.
        // SM resolves the public zero default. A legacy/direct registration with
        // zero slots has no explicit window; retain its hard-reservation behavior.
        let window = if storage_class == StorageClass::Memory && policy.cache != 0 {
            let bytes = u64::from(policy.cache) * u64::from(policy.min_capacity);
            match &state.memory_window {
                Some(existing) if existing.bytes != bytes => {
                    return err_frame(
                        ErrorCode::InvalidRequest,
                        "Memory window changed during registration",
                    );
                }
                Some(_) => None,
                None => match self.arena_budget.admit(bytes) {
                    Some(window) => Some(window),
                    None => {
                        return err_frame(
                            ErrorCode::ResourceExhausted,
                            "Memory retention floor exceeds extent node admission budget",
                        );
                    }
                },
            }
        } else {
            None
        };

        self.clear_older_forward_quarantine(stream_id, epoch);

        stream.apply_policy_with_state(state, storage_class, timestamp_type, policy);

        let role_name = if role == ROLE_PRIMARY {
            "Primary"
        } else {
            &format!("Secondary-{}", role)
        };
        let effective_replica_addrs = if role == ROLE_PRIMARY {
            replica_addrs
        } else {
            Vec::new()
        };
        let addrs_info = if effective_replica_addrs.is_empty() {
            "none".to_string()
        } else {
            effective_replica_addrs.join(", ")
        };

        let ri = Arc::new(ReplicaInfo {
            stream_id,
            extent_id,
            epoch,
            role,
            replication_factor,
            replica_addrs: effective_replica_addrs,
        });

        let downstream_txs: SmallVec<[crate::downstream::DownstreamSender; 4]> = if ri.is_primary()
        {
            stream.init_ack_queue(
                epoch,
                ri.required_secondary_acks(),
                self.replication_timeout,
            );
            self.downstream
                .get()
                .map(|pool| {
                    ri.replica_addrs
                        .iter()
                        .map(|addr| pool.get_or_create_sender(addr, stream_id))
                        .collect()
                })
                .unwrap_or_default()
        } else {
            SmallVec::new()
        };

        let clear_init_forward = ri.is_primary() && replication_factor >= 2;
        state.writer_token = writer_token;
        match stream.try_register_extent_with_role_with_state(
            state,
            RegisterExtentSpec {
                id: extent_id,
                start_offset,
                epoch,
                extent_capacity: policy.min_capacity,
                replica: Arc::clone(&ri),
                clear_init_forward,
                downstream_txs: Some(downstream_txs),
                timestamp_floor_ms,
                trim_offset,
            },
        ) {
            Ok(Some(existing)) => {
                if existing != start_offset {
                    warn!(
                        "RegisterExtent start_offset mismatch: stream={}, extent={}, existing={}, from_sm={} — keeping existing",
                        stream_id, extent_id, existing.0, start_offset.0,
                    );
                }
            }
            Ok(None) => {}
            Err(e) => {
                return err_frame(e.wire_error_code(), &e.to_string());
            }
        }

        if window.is_some() || storage_class != StorageClass::Memory {
            state.memory_window = window;
        }
        if let Some(ticket) = init
            && let Err((code, msg)) = ticket.submit(stream)
        {
            return err_frame(code, &msg);
        }
        if !ri.is_primary() {
            stream.deactivate_ack_queue();
        }
        if !existed_at_same_epoch {
            stream.set_producer_state_table_with_state(
                state,
                decoded_producer_state.unwrap_or_default(),
            );
        }

        info!(
            "RegisterExtent: stream={}, extent={}, role={role_name}, rf={}, secondaries=[{addrs_info}]",
            stream_id, extent_id, replication_factor,
        );

        Frame::new(
            VariableHeader::RegisterExtentAck {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        )
    }
}

use std::sync::Arc;

use common::config::{
    DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY, DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::types::{ErrorCode, ExtentId, ExtentPolicy, ROLE_PRIMARY};
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{ExtentNodeStore, ReplicaInfo};

impl ExtentNodeStore {
    /// Handle RegisterExtent from StreamManager: assign this ExtentNode a role in broadcast replication.
    ///
    /// Creates the stream locally (with the StreamManager-assigned stream_id) and stores replica info.
    pub(crate) fn handle_register_extent(&self, frame: Frame) -> Frame {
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
                    ErrorCode::InternalError,
                    "invalid RegisterExtent frame",
                    ExtentId(0),
                );
            }
        };

        let stream_id = config.stream_id;
        let epoch = config.epoch;
        let replication_factor = config.replication_factor;

        // Normalize capacity bounds and growth factor: 0 means use default.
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
                ErrorCode::InternalError,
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

        // Serialize role transitions with ForwardInitExtent. This is a cold path
        // and must atomically publish the role/epoch together with extent state.
        let _transition = self.role_transition.write().unwrap();
        if self.is_epoch_sealed(stream_id, epoch) {
            return Frame::error_from_request(
                &frame,
                ErrorCode::EpochStale,
                "epoch has already been sealed",
                extent_id,
            );
        }
        if let Some(existing) = self.replicas.pin().get(&stream_id) {
            if existing.epoch.0 > epoch.0 {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::EpochStale,
                    "stale RegisterExtent epoch",
                    extent_id,
                );
            }
            // Idempotent retry after this replica already autonomously rolled over
            // past `extent_id` within the same epoch: preserve newer extent state.
            if existing.epoch == epoch
                && existing.extent_id.0 > extent_id.0
                && existing.role == role
            {
                return Frame::new(
                    VariableHeader::RegisterExtentAck {
                        request_id: frame.request_id(),
                        stream_id,
                        extent_id,
                    },
                    None,
                );
            }
        }
        self.clear_older_forward_quarantine(stream_id, epoch);

        // Hard node-level memory budget is enforced atomically inside
        // `Stream::try_register_extent_if_absent` AFTER eligible eviction and
        // pool recycling (OPEN-001).
        let existed_at_same_epoch = self
            .replicas
            .pin()
            .get(&stream_id)
            .is_some_and(|existing| existing.epoch == epoch);

        // IDP-003: Validate & decode `producer_state` BEFORE mutating stream/replica state so
        // a corrupt snapshot fails `RegisterExtent` cleanly instead of bringing the new epoch up
        // with a silently wiped deduplication table.
        let decoded_producer_state = if !existed_at_same_epoch
            && let Some(bytes) = producer_state.as_deref().filter(|b| !b.is_empty())
        {
            match crate::producer_state::ProducerStateTable::decode_snapshot(bytes) {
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

        let stream_existed = self.streams.pin().contains_key(&stream_id);
        self.try_create_stream(
            stream_id,
            config.storage_class,
            config.timestamp_type,
            &policy,
        );

        let streams_guard = self.streams.pin();
        if let Some(stream) = streams_guard.get(&stream_id) {
            if stream
                .with_extent(extent_id, |extent| extent.epoch != epoch)
                .unwrap_or(false)
            {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::EpochStale,
                    "extent id already belongs to another epoch",
                    extent_id,
                );
            }
            match stream.try_register_extent_if_absent(
                extent_id,
                start_offset,
                epoch,
                policy.min_capacity,
            ) {
                Ok(Some(existing)) => {
                    if existing != start_offset {
                        warn!(
                            "RegisterExtent start_offset mismatch: stream={}, extent={}, existing={}, from_sm={} — keeping existing",
                            stream_id, extent_id, existing.0, start_offset.0,
                        );
                    }
                    stream.set_epoch(epoch);
                }
                Ok(None) => {}
                Err(e) => {
                    if !stream_existed && stream.active_extent_id().is_none() {
                        streams_guard.remove(&stream_id);
                    }
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        &e.to_string(),
                        extent_id,
                    );
                }
            }
            stream.apply_epoch_metadata(timestamp_floor_ms, trim_offset);
            // Hydrate ProducerStateTable on initial creation or epoch transition without
            // clobbering live state on an idempotent same-epoch RegisterExtent retry.
            if !existed_at_same_epoch {
                stream.set_producer_state_table(decoded_producer_state.unwrap_or_default());
            }
        }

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
        info!(
            "RegisterExtent: stream={}, extent={}, role={role_name}, rf={}, secondaries=[{addrs_info}]",
            stream_id, extent_id, replication_factor,
        );

        let ri = ReplicaInfo {
            stream_id,
            extent_id,
            epoch,
            role,
            replication_factor,
            replica_addrs: effective_replica_addrs,
        };

        // If this node is Primary, initialize an AckQueue and downstream topology.
        // Because SM eagerly registers `extent_id` on all Secondaries before clients
        // discover the epoch, clear `FLAG_INIT_FORWARD` so the first write skips
        // sending a redundant `ForwardInitExtent`.
        if ri.is_primary() {
            if let Some(stream) = streams_guard.get(&stream_id) {
                stream.init_ack_queue(
                    epoch,
                    ri.required_secondary_acks(),
                    self.replication_timeout,
                );
                if replication_factor >= 2 {
                    stream.clear_extent_init_forward(extent_id);
                }
            }

            // Replace the cached topology even when RF=1 so sender handles from
            // an older Primary assignment cannot survive re-registration.
            let txs = self
                .downstream
                .get()
                .map(|pool| {
                    ri.replica_addrs
                        .iter()
                        .map(|addr| pool.get_or_create_sender(addr, stream_id))
                        .collect()
                })
                .unwrap_or_default();
            if let Some(stream) = streams_guard.get(&stream_id) {
                stream.set_downstream_txs(txs);
            }
        } else if let Some(stream) = streams_guard.get(&stream_id) {
            stream.deactivate_ack_queue();
            stream.set_downstream_txs(Vec::new());
        }

        self.replicas.pin().insert(stream_id, Arc::new(ri));

        Frame::new(
            VariableHeader::RegisterExtentAck {
                request_id: frame.request_id(),
                stream_id,
                extent_id,
            },
            None,
        )
    }
}

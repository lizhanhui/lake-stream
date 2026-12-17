use bytes::Bytes;
use common::errors::{InvalidFrameSnafu, StorageError};
use common::types::{
    EntrySequence, Epoch, EpochTransitionEventInfo, EpochTransitionInfo, ErrorCode, ExtentId,
    ExtentInfo, ExtentPolicy, ExtentState, ExtentSummary, HealReplicaAction, IsolateMode,
    NodeDetail, NodeMetrics, NodeState, ReplicaDetail, StorageClass, TimestampType,
};

use crate::fb::lake_stream::rpc as fb;

#[inline]
pub(super) fn missing_table() -> StorageError {
    InvalidFrameSnafu {
        message: "missing FlatBuffers message table for union tag",
    }
    .build()
}

#[inline]
pub(super) fn from_fb_storage_class(sc: fb::StorageClass) -> Result<StorageClass, StorageError> {
    StorageClass::from_u8(sc.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown StorageClass value: {}", sc.0),
        }
        .build()
    })
}

#[inline]
pub(super) fn from_fb_timestamp_type(tt: fb::TimestampType) -> Result<TimestampType, StorageError> {
    TimestampType::from_u8(tt.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown TimestampType value: {}", tt.0),
        }
        .build()
    })
}

#[inline]
pub(super) fn from_fb_extent_state(state: fb::ExtentState) -> ExtentState {
    ExtentState::from_u8(state.0).unwrap_or(ExtentState::Unspecified)
}

#[inline]
pub(super) fn from_fb_node_state(state: fb::NodeState) -> NodeState {
    NodeState::from_u8(state.0).unwrap_or(NodeState::Unspecified)
}

#[inline]
pub(super) fn from_fb_isolate_mode(mode: fb::IsolateMode) -> IsolateMode {
    IsolateMode::from_u8(mode.0).unwrap_or(IsolateMode::Planned)
}

#[inline]
pub(super) fn from_fb_heal_replica_action(
    action: fb::HealReplicaAction,
) -> Result<HealReplicaAction, StorageError> {
    HealReplicaAction::from_u8(action.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown HealReplicaAction value: {}", action.0),
        }
        .build()
    })
}

#[inline]
pub(super) fn from_fb_node_metrics(m: Option<fb::NodeMetrics<'_>>) -> NodeMetrics {
    match m {
        Some(m) => NodeMetrics {
            available_memory_bytes: m.available_memory_bytes(),
            total_memory_bytes: m.total_memory_bytes(),
            appends_per_sec: m.appends_per_sec(),
            active_extent_count: m.active_extent_count(),
            bytes_written_per_sec: m.bytes_written_per_sec(),
        },
        None => NodeMetrics::default(),
    }
}

pub(super) fn from_fb_node_detail(n: fb::NodeDetail<'_>) -> NodeDetail {
    NodeDetail {
        node_id: n.node_id().unwrap_or_default().to_string(),
        addr: n.addr().unwrap_or_default().to_string(),
        state: from_fb_node_state(n.state()),
        drain_mode: n
            .has_drain_mode()
            .then(|| from_fb_isolate_mode(n.drain_mode())),
        availability_zone: n.availability_zone().unwrap_or_default().to_string(),
        placement_group: n.placement_group().unwrap_or_default().to_string(),
        incarnation_id: n.incarnation_id(),
        heartbeat_interval_ms: n.heartbeat_interval_ms(),
        last_heartbeat_age_ms: n.last_heartbeat_age_ms(),
        metrics: n.metrics().map(|m| from_fb_node_metrics(Some(m))),
        active_primary_count: n.active_primary_count(),
        active_secondary_count: n.active_secondary_count(),
        unflushed_immutable_s3_count: n.unflushed_immutable_s3_count(),
        at_risk_immutable_s3_count: n.at_risk_immutable_s3_count(),
        drain_safe: n.drain_safe(),
        journal_enabled: n.journal_enabled(),
    }
}

pub(super) fn from_fb_node_details(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::NodeDetail<'_>>>>,
) -> Vec<NodeDetail> {
    match vec {
        Some(v) => v.iter().map(from_fb_node_detail).collect(),
        None => Vec::new(),
    }
}

pub(super) fn from_fb_epoch_transitions(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::EpochTransitionInfo<'_>>>>,
) -> Vec<EpochTransitionInfo> {
    let Some(vec) = vec else {
        return Vec::new();
    };
    vec.iter()
        .map(|t| {
            let events = match t.events() {
                Some(evs) => evs
                    .iter()
                    .map(|ev| EpochTransitionEventInfo {
                        axis: ev.axis().unwrap_or_default().to_string(),
                        from_state: ev.from_state().unwrap_or_default().to_string(),
                        to_state: ev.to_state().unwrap_or_default().to_string(),
                        reason: ev.reason().filter(|s| !s.is_empty()).map(str::to_string),
                        actor: ev.actor().filter(|s| !s.is_empty()).map(str::to_string),
                        age_secs: ev.age_secs(),
                    })
                    .collect(),
                None => Vec::new(),
            };
            EpochTransitionInfo {
                stream_id: t.stream_id(),
                epoch: t.epoch(),
                kind: t.kind().unwrap_or_default().to_string(),
                activation: t.activation().unwrap_or_default().to_string(),
                phase2: t.phase2().unwrap_or_default().to_string(),
                prev_extent_id: t.has_prev().then(|| t.prev_extent_id() as u32),
                prev_start_offset: t.has_prev().then(|| t.prev_start_offset()),
                prev_end_offset: t.has_prev().then(|| t.prev_end_offset()),
                new_extent_id: t.has_new().then(|| t.new_extent_id() as u32),
                register_attempts: t.register_attempts(),
                phase2_attempts: t.phase2_attempts(),
                last_error: t.last_error().filter(|s| !s.is_empty()).map(str::to_string),
                owner: t.owner().filter(|s| !s.is_empty()).map(str::to_string),
                version: t.version(),
                updated_age_secs: t.updated_age_secs(),
                events,
            }
        })
        .collect()
}

pub(super) fn from_fb_extent_summaries(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::ExtentSummary<'_>>>>,
) -> Vec<ExtentSummary> {
    match vec {
        Some(v) => v
            .iter()
            .map(|s| ExtentSummary {
                extent_id: ExtentId(s.extent_id()),
                start_offset: s.start_offset(),
                end_offset: s.end_offset(),
                state: from_fb_extent_state(s.state()),
                first_timestamp_ms: s.first_timestamp_ms(),
                max_timestamp_ms: s.max_timestamp_ms(),
            })
            .collect(),
        None => Vec::new(),
    }
}

pub(super) fn from_fb_extent_infos(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::ExtentInfo<'_>>>>,
) -> Vec<ExtentInfo> {
    match vec {
        Some(v) => v
            .iter()
            .map(|ext| {
                let replicas = match ext.replicas() {
                    Some(reps) => reps
                        .iter()
                        .map(|r| ReplicaDetail {
                            node_addr: r.node_addr().unwrap_or_default().to_string(),
                            role: r.role(),
                            is_alive: r.is_alive(),
                        })
                        .collect(),
                    None => Vec::new(),
                };
                let s3_key = ext.s3_key().filter(|s| !s.is_empty()).map(str::to_string);
                ExtentInfo {
                    extent_id: ext.extent_id(),
                    start_offset: ext.start_offset(),
                    end_offset: ext.end_offset(),
                    state: from_fb_extent_state(ext.state()),
                    epoch: Epoch(ext.epoch()),
                    replicas,
                    s3_key,
                    first_timestamp_ms: ext.first_timestamp_ms(),
                    max_timestamp_ms: ext.max_timestamp_ms(),
                }
            })
            .collect(),
        None => Vec::new(),
    }
}

#[inline]
pub(super) fn from_fb_error_code(code: fb::ErrorCode) -> Result<ErrorCode, StorageError> {
    ErrorCode::from_u16(code.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown ErrorCode value: {}", code.0),
        }
        .build()
    })
}

#[inline]
pub(super) fn from_fb_policy(p: Option<&fb::ExtentPolicy>) -> ExtentPolicy {
    match p {
        Some(p) => ExtentPolicy {
            cache: p.cache(),
            min_capacity: p.min_capacity(),
            max_capacity: p.max_capacity(),
            scale_factor: p.scale_factor(),
            enable_extent_pool: p.enable_extent_pool(),
        },
        None => ExtentPolicy::default(),
    }
}

pub(super) fn from_fb_sequences(
    vec: Option<flatbuffers::Vector<'_, fb::EntrySequenceMeta>>,
) -> Vec<EntrySequence> {
    match vec {
        Some(v) => v
            .iter()
            .map(|s| EntrySequence {
                producer_id: s.producer_id(),
                producer_epoch: s.producer_epoch(),
                base_sequence: s.base_sequence(),
            })
            .collect(),
        None => Vec::new(),
    }
}

pub(super) fn from_fb_bytes(vec: Option<flatbuffers::Vector<'_, u8>>) -> Option<Bytes> {
    vec.filter(|v| !v.is_empty())
        .map(|v| Bytes::copy_from_slice(v.bytes()))
}

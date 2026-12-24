use common::errors::{InvalidFrameSnafu, StorageError};
use common::types::{
    EntrySequence, EpochTransitionEventInfo, EpochTransitionInfo, ErrorCode, ExtentInfo,
    ExtentPolicy, ExtentProgressEntry, ExtentState, ExtentSummary, HealReplicaAction, IsolateMode,
    NodeDetail, NodeMetrics, NodeState, StorageClass, TimestampType,
};
use flatbuffers::FlatBufferBuilder;

use crate::fb::lake_stream::rpc as fb;

pub(super) type EncodedMessage = (
    fb::Message,
    flatbuffers::WIPOffset<flatbuffers::UnionWIPOffset>,
);

#[inline]
pub(super) fn to_fb_storage_class(sc: StorageClass) -> fb::StorageClass {
    match sc {
        StorageClass::S3 => fb::StorageClass::S3,
        StorageClass::Memory => fb::StorageClass::Memory,
        StorageClass::JournalS3 => fb::StorageClass::JournalS3,
    }
}

#[inline]
pub(super) fn to_fb_timestamp_type(tt: TimestampType) -> fb::TimestampType {
    match tt {
        TimestampType::LogAppendTime => fb::TimestampType::LogAppendTime,
        TimestampType::CreateTime => fb::TimestampType::CreateTime,
    }
}

#[inline]
pub(super) fn to_fb_extent_state(state: ExtentState) -> fb::ExtentState {
    match state {
        ExtentState::Unspecified => fb::ExtentState::Unspecified,
        ExtentState::Mutable => fb::ExtentState::Mutable,
        ExtentState::Immutable => fb::ExtentState::Immutable,
        ExtentState::Flushed => fb::ExtentState::Flushed,
    }
}

#[inline]
pub(super) fn to_fb_node_state(state: NodeState) -> fb::NodeState {
    match state {
        NodeState::Unspecified => fb::NodeState::Unspecified,
        NodeState::Alive => fb::NodeState::Alive,
        NodeState::Dead => fb::NodeState::Dead,
        NodeState::Draining => fb::NodeState::Draining,
    }
}

#[inline]
pub(super) fn to_fb_isolate_mode(mode: IsolateMode) -> fb::IsolateMode {
    match mode {
        IsolateMode::Planned => fb::IsolateMode::Planned,
        IsolateMode::Panic => fb::IsolateMode::Panic,
    }
}

#[inline]
pub(super) fn to_fb_heal_replica_action(action: HealReplicaAction) -> fb::HealReplicaAction {
    match action {
        HealReplicaAction::Healed => fb::HealReplicaAction::Healed,
        HealReplicaAction::SkippedNoSpare => fb::HealReplicaAction::SkippedNoSpare,
        HealReplicaAction::SkippedStaleEpoch => fb::HealReplicaAction::SkippedStaleEpoch,
    }
}

pub(super) fn build_fb_node_metrics<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    m: &NodeMetrics,
) -> flatbuffers::WIPOffset<fb::NodeMetrics<'a>> {
    fb::NodeMetrics::create(
        fbb,
        &fb::NodeMetricsArgs {
            available_memory_bytes: m.available_memory_bytes,
            total_memory_bytes: m.total_memory_bytes,
            appends_per_sec: m.appends_per_sec,
            active_extent_count: m.active_extent_count,
            bytes_written_per_sec: m.bytes_written_per_sec,
        },
    )
}

pub(super) fn build_fb_node_detail<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    node: &NodeDetail,
) -> flatbuffers::WIPOffset<fb::NodeDetail<'a>> {
    let node_id = fbb.create_string(&node.node_id);
    let addr = fbb.create_string(&node.addr);
    let availability_zone = fbb.create_string(&node.availability_zone);
    let placement_group = fbb.create_string(&node.placement_group);
    let metrics = node.metrics.as_ref().map(|m| build_fb_node_metrics(fbb, m));
    fb::NodeDetail::create(
        fbb,
        &fb::NodeDetailArgs {
            node_id: Some(node_id),
            addr: Some(addr),
            state: to_fb_node_state(node.state),
            availability_zone: Some(availability_zone),
            placement_group: Some(placement_group),
            incarnation_id: node.incarnation_id,
            heartbeat_interval_ms: node.heartbeat_interval_ms,
            last_heartbeat_age_ms: node.last_heartbeat_age_ms,
            metrics,
            active_primary_count: node.active_primary_count,
            active_secondary_count: node.active_secondary_count,
            unflushed_immutable_s3_count: node.unflushed_immutable_s3_count,
            at_risk_immutable_s3_count: node.at_risk_immutable_s3_count,
            drain_safe: node.drain_safe,
            has_drain_mode: node.drain_mode.is_some(),
            drain_mode: to_fb_isolate_mode(node.drain_mode.unwrap_or_default()),
            journal_enabled: node.journal_enabled,
        },
    )
}

pub(super) fn build_fb_node_details<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    nodes: &[NodeDetail],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::NodeDetail<'a>>>,
    >,
> {
    if nodes.is_empty() {
        return None;
    }
    let items: Vec<_> = nodes.iter().map(|n| build_fb_node_detail(fbb, n)).collect();
    Some(fbb.create_vector(&items))
}

pub(super) fn build_fb_epoch_transition_event<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    ev: &EpochTransitionEventInfo,
) -> flatbuffers::WIPOffset<fb::EpochTransitionEventInfo<'a>> {
    let axis = fbb.create_string(&ev.axis);
    let from_state = fbb.create_string(&ev.from_state);
    let to_state = fbb.create_string(&ev.to_state);
    let reason = fbb.create_string(ev.reason.as_deref().unwrap_or_default());
    let actor = fbb.create_string(ev.actor.as_deref().unwrap_or_default());
    fb::EpochTransitionEventInfo::create(
        fbb,
        &fb::EpochTransitionEventInfoArgs {
            axis: Some(axis),
            from_state: Some(from_state),
            to_state: Some(to_state),
            reason: Some(reason),
            actor: Some(actor),
            age_secs: ev.age_secs,
        },
    )
}

pub(super) fn build_fb_epoch_transition<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    t: &EpochTransitionInfo,
) -> flatbuffers::WIPOffset<fb::EpochTransitionInfo<'a>> {
    let kind = fbb.create_string(&t.kind);
    let activation = fbb.create_string(&t.activation);
    let phase2 = fbb.create_string(&t.phase2);
    let last_error = fbb.create_string(t.last_error.as_deref().unwrap_or_default());
    let owner = fbb.create_string(t.owner.as_deref().unwrap_or_default());
    let events: Vec<_> = t
        .events
        .iter()
        .map(|ev| build_fb_epoch_transition_event(fbb, ev))
        .collect();
    let events_off = if events.is_empty() {
        None
    } else {
        Some(fbb.create_vector(&events))
    };
    fb::EpochTransitionInfo::create(
        fbb,
        &fb::EpochTransitionInfoArgs {
            stream_id: t.stream_id,
            epoch: t.epoch,
            kind: Some(kind),
            activation: Some(activation),
            phase2: Some(phase2),
            has_prev: t.prev_extent_id.is_some(),
            prev_extent_id: t.prev_extent_id.unwrap_or(0) as u64,
            prev_start_offset: t.prev_start_offset.unwrap_or(0),
            prev_end_offset: t.prev_end_offset.unwrap_or(0),
            has_new: t.new_extent_id.is_some(),
            new_extent_id: t.new_extent_id.unwrap_or(0) as u64,
            register_attempts: t.register_attempts,
            phase2_attempts: t.phase2_attempts,
            last_error: Some(last_error),
            owner: Some(owner),
            version: t.version,
            updated_age_secs: t.updated_age_secs,
            events: events_off,
        },
    )
}

pub(super) fn build_fb_epoch_transitions<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    transitions: &[EpochTransitionInfo],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::EpochTransitionInfo<'a>>>,
    >,
> {
    if transitions.is_empty() {
        return None;
    }
    let items: Vec<_> = transitions
        .iter()
        .map(|t| build_fb_epoch_transition(fbb, t))
        .collect();
    Some(fbb.create_vector(&items))
}

pub(super) fn build_fb_progress_entries<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    entries: &[ExtentProgressEntry],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::ExtentProgressEntry<'a>>>,
    >,
> {
    if entries.is_empty() {
        return None;
    }
    let items: Vec<_> = entries
        .iter()
        .map(|e| {
            fb::ExtentProgressEntry::create(
                fbb,
                &fb::ExtentProgressEntryArgs {
                    stream_id: e.stream_id.0,
                    epoch: e.epoch.0,
                    extent_id: e.extent_id.0,
                    current_offset: e.current_offset.0,
                },
            )
        })
        .collect();
    Some(fbb.create_vector(&items))
}

pub(super) fn build_fb_extent_summaries<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    summaries: &[ExtentSummary],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::ExtentSummary<'a>>>,
    >,
> {
    if summaries.is_empty() {
        return None;
    }
    let items: Vec<_> = summaries
        .iter()
        .map(|s| {
            fb::ExtentSummary::create(
                fbb,
                &fb::ExtentSummaryArgs {
                    extent_id: s.extent_id.0,
                    start_offset: s.start_offset,
                    end_offset: s.end_offset,
                    state: to_fb_extent_state(s.state),
                    first_timestamp_ms: s.first_timestamp_ms,
                    max_timestamp_ms: s.max_timestamp_ms,
                },
            )
        })
        .collect();
    Some(fbb.create_vector(&items))
}

pub(super) fn build_fb_extent_infos<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    extents: &[ExtentInfo],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::ExtentInfo<'a>>>,
    >,
> {
    if extents.is_empty() {
        return None;
    }
    let items: Vec<_> = extents
        .iter()
        .map(|ext| {
            let replicas = if ext.replicas.is_empty() {
                None
            } else {
                let reps: Vec<_> = ext
                    .replicas
                    .iter()
                    .map(|r| {
                        let addr_off = fbb.create_string(&r.node_addr);
                        fb::ReplicaDetail::create(
                            fbb,
                            &fb::ReplicaDetailArgs {
                                node_addr: Some(addr_off),
                                role: r.role,
                                is_alive: r.is_alive,
                            },
                        )
                    })
                    .collect();
                Some(fbb.create_vector(&reps))
            };
            let s3_key = ext
                .s3_key
                .as_deref()
                .filter(|k| !k.is_empty())
                .map(|k| fbb.create_string(k));
            fb::ExtentInfo::create(
                fbb,
                &fb::ExtentInfoArgs {
                    extent_id: ext.extent_id,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    state: to_fb_extent_state(ext.state),
                    epoch: ext.epoch.0,
                    replicas,
                    s3_key,
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                },
            )
        })
        .collect();
    Some(fbb.create_vector(&items))
}

#[inline]
pub(super) fn to_fb_error_code(code: ErrorCode) -> fb::ErrorCode {
    match code {
        ErrorCode::Ok => fb::ErrorCode::Ok,
        ErrorCode::UnknownStream => fb::ErrorCode::UnknownStream,
        ErrorCode::InvalidOffset => fb::ErrorCode::InvalidOffset,
        ErrorCode::EpochSealed => fb::ErrorCode::EpochSealed,
        ErrorCode::InternalError => fb::ErrorCode::InternalError,
        ErrorCode::EpochStale => fb::ErrorCode::EpochStale,
        ErrorCode::NotPrimary => fb::ErrorCode::NotPrimary,
        ErrorCode::OutOfOrderSequence => fb::ErrorCode::OutOfOrderSequence,
        ErrorCode::InvalidProducerEpoch => fb::ErrorCode::InvalidProducerEpoch,
        ErrorCode::UnknownProducerId => fb::ErrorCode::UnknownProducerId,
        ErrorCode::ReplicationTimeout => fb::ErrorCode::ReplicationTimeout,
        ErrorCode::InvalidRequest => fb::ErrorCode::InvalidRequest,
        ErrorCode::PayloadTooLarge => fb::ErrorCode::PayloadTooLarge,
        ErrorCode::ResourceExhausted => fb::ErrorCode::ResourceExhausted,
        ErrorCode::NodeShuttingDown => fb::ErrorCode::NodeShuttingDown,
        ErrorCode::UnknownNode => fb::ErrorCode::UnknownNode,
        ErrorCode::SealRequired => fb::ErrorCode::SealRequired,
        ErrorCode::StreamAlreadyExists => fb::ErrorCode::StreamAlreadyExists,
        ErrorCode::WriterFenced => fb::ErrorCode::WriterFenced,
    }
}

pub(super) fn build_fb_sequences<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    sequences: &[EntrySequence],
) -> Option<flatbuffers::WIPOffset<flatbuffers::Vector<'a, fb::EntrySequenceMeta>>> {
    if sequences.is_empty() || sequences.iter().all(|s| !s.is_enabled()) {
        return None;
    }
    let items: Vec<fb::EntrySequenceMeta> = sequences
        .iter()
        .map(|s| fb::EntrySequenceMeta::new(s.producer_id, s.producer_epoch, 0, s.base_sequence))
        .collect();
    Some(fbb.create_vector(&items))
}

pub(super) fn build_fb_bytes<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    data: Option<&bytes::Bytes>,
) -> Option<flatbuffers::WIPOffset<flatbuffers::Vector<'a, u8>>> {
    data.filter(|b| !b.is_empty()).map(|b| fbb.create_vector(b))
}

#[inline]
pub(super) fn to_fb_policy(p: ExtentPolicy) -> fb::ExtentPolicy {
    fb::ExtentPolicy::new(
        p.cache,
        p.min_capacity,
        p.max_capacity,
        p.scale_factor,
        p.enable_extent_pool,
    )
}

pub(super) fn checked_str<'a>(field: &str, bytes: &'a [u8]) -> Result<&'a str, StorageError> {
    std::str::from_utf8(bytes).map_err(|e| {
        InvalidFrameSnafu {
            message: format!("{field} is not valid UTF-8: {e}"),
        }
        .build()
    })
}

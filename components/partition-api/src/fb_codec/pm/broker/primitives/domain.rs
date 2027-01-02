//! FlatBuffers encoders/decoders for ATG, Kafka groups/offsets, routes, and staging DTOs.

use flatbuffers::{FlatBufferBuilder, WIPOffset};

use super::{decode_extent_policy, decode_peer, encode_extent_policy, encode_peer};
use crate::broker::{
    AbortVersionRequest, AtgBranchEntry, AtgBranchKind, AtgNamespaceRoot, AtgStreamSpec,
    AtgStreamState, BeginVersionRequest, CommitVersionRequest, CoordinatorToken,
    FetchedOffsetRecord, GroupHeader, GroupMemberDescriptor, GroupPayloadManifest, GroupStateKind,
    ListedGroupEntry, OffsetCommitItem, OffsetFetchRequestTopic, OffsetItemStatus,
    PendingAtgStreamRecord, PendingRouteCleanup, PutPartRequest, RetiredGroupUpload,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_opt_uuid, decode_uuid, encode_uuid};
use crate::{Result, invalid};

pub(in super::super) fn encode_atg_ns(ns: AtgNamespaceRoot) -> fb::AtgNamespaceKind {
    match ns {
        AtgNamespaceRoot::Standard => fb::AtgNamespaceKind::Standard,
        AtgNamespaceRoot::SystemDollar => fb::AtgNamespaceKind::SystemDollar,
    }
}

pub(in super::super) fn decode_atg_ns(ns: fb::AtgNamespaceKind) -> Result<AtgNamespaceRoot> {
    match ns {
        fb::AtgNamespaceKind::Standard => Ok(AtgNamespaceRoot::Standard),
        fb::AtgNamespaceKind::SystemDollar => Ok(AtgNamespaceRoot::SystemDollar),
        _ => Err(invalid("unknown AtgNamespaceKind")),
    }
}

pub(in super::super) fn encode_atg_spec<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: AtgStreamSpec,
) -> WIPOffset<fb::AtgStreamSpecFb<'a>> {
    let extent_policy = encode_extent_policy(fbb, s.extent_policy);
    fb::AtgStreamSpecFb::create(
        fbb,
        &fb::AtgStreamSpecFbArgs {
            replication_factor: s.replication_factor,
            storage_class: s.storage_class,
            timestamp_type: s.timestamp_type,
            extent_policy: Some(extent_policy),
        },
    )
}

pub(in super::super) fn decode_atg_spec(s: fb::AtgStreamSpecFb<'_>) -> Result<AtgStreamSpec> {
    Ok(AtgStreamSpec {
        replication_factor: s.replication_factor(),
        storage_class: s.storage_class(),
        timestamp_type: s.timestamp_type(),
        extent_policy: decode_extent_policy(
            s.extent_policy()
                .ok_or_else(|| invalid("missing AtgStreamSpecFb.extent_policy"))?,
        ),
    })
}

pub(in super::super) fn encode_atg_state(s: AtgStreamState) -> fb::AtgStreamStateKind {
    match s {
        AtgStreamState::Provisioning => fb::AtgStreamStateKind::Provisioning,
        AtgStreamState::Ready => fb::AtgStreamStateKind::Ready,
    }
}

pub(in super::super) fn decode_atg_state(s: fb::AtgStreamStateKind) -> Result<AtgStreamState> {
    match s {
        fb::AtgStreamStateKind::Provisioning => Ok(AtgStreamState::Provisioning),
        fb::AtgStreamStateKind::Ready => Ok(AtgStreamState::Ready),
        _ => Err(invalid("unknown AtgStreamStateKind")),
    }
}

pub(in super::super) fn encode_atg_branch_entry<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    e: &AtgBranchEntry,
) -> WIPOffset<fb::AtgBranchEntryFb<'a>> {
    let branch_kind = match e.branch_kind {
        AtgBranchKind::ExactSegment => fb::AtgBranchKindFb::ExactSegment,
        AtgBranchKind::GeneralizedWildcard => fb::AtgBranchKindFb::GeneralizedWildcard,
        AtgBranchKind::TerminalStream => fb::AtgBranchKindFb::TerminalStream,
    };
    let segment = fbb.create_string(&e.segment);
    fb::AtgBranchEntryFb::create(
        fbb,
        &fb::AtgBranchEntryFbArgs {
            atg_epoch: e.atg_epoch,
            parent_node_id: e.parent_node_id,
            branch_kind,
            segment: Some(segment),
            child_node_id: e.child_node_id,
            has_terminal_stream_id: e.terminal_stream_id.is_some(),
            terminal_stream_id: e.terminal_stream_id.unwrap_or(0),
        },
    )
}

pub(in super::super) fn decode_atg_branch_entry(
    e: fb::AtgBranchEntryFb<'_>,
) -> Result<AtgBranchEntry> {
    let branch_kind = match e.branch_kind() {
        fb::AtgBranchKindFb::ExactSegment => AtgBranchKind::ExactSegment,
        fb::AtgBranchKindFb::GeneralizedWildcard => AtgBranchKind::GeneralizedWildcard,
        fb::AtgBranchKindFb::TerminalStream => AtgBranchKind::TerminalStream,
        _ => return Err(invalid("unknown AtgBranchKindFb")),
    };
    Ok(AtgBranchEntry {
        atg_epoch: e.atg_epoch(),
        parent_node_id: e.parent_node_id(),
        branch_kind,
        segment: e.segment().unwrap_or_default().to_owned(),
        child_node_id: e.child_node_id(),
        terminal_stream_id: e.has_terminal_stream_id().then(|| e.terminal_stream_id()),
    })
}

pub(in super::super) fn encode_pending_atg_stream<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &PendingAtgStreamRecord,
) -> WIPOffset<fb::PendingAtgStreamFb<'a>> {
    let route_pattern = fbb.create_string(&s.route_pattern);
    let spec = encode_atg_spec(fbb, s.spec);
    fb::PendingAtgStreamFb::create(
        fbb,
        &fb::PendingAtgStreamFbArgs {
            route_hash: s.route_hash,
            parent_node_id: s.parent_node_id,
            route_pattern: Some(route_pattern),
            spec: Some(spec),
        },
    )
}

pub(in super::super) fn decode_pending_atg_stream(
    s: fb::PendingAtgStreamFb<'_>,
) -> Result<PendingAtgStreamRecord> {
    Ok(PendingAtgStreamRecord {
        route_hash: s.route_hash(),
        parent_node_id: s.parent_node_id(),
        route_pattern: s
            .route_pattern()
            .ok_or_else(|| invalid("missing PendingAtgStreamFb.route_pattern"))?
            .to_owned(),
        spec: decode_atg_spec(
            s.spec()
                .ok_or_else(|| invalid("missing PendingAtgStreamFb.spec"))?,
        )?,
    })
}

pub(in super::super) fn encode_group_state(s: GroupStateKind) -> fb::GroupStateKindFb {
    match s {
        GroupStateKind::Empty => fb::GroupStateKindFb::Empty,
        GroupStateKind::PreparingRebalance => fb::GroupStateKindFb::PreparingRebalance,
        GroupStateKind::CompletingRebalance => fb::GroupStateKindFb::CompletingRebalance,
        GroupStateKind::Stable => fb::GroupStateKindFb::Stable,
        GroupStateKind::Dead => fb::GroupStateKindFb::Dead,
    }
}

pub(in super::super) fn decode_group_state(s: fb::GroupStateKindFb) -> Result<GroupStateKind> {
    match s {
        fb::GroupStateKindFb::Empty => Ok(GroupStateKind::Empty),
        fb::GroupStateKindFb::PreparingRebalance => Ok(GroupStateKind::PreparingRebalance),
        fb::GroupStateKindFb::CompletingRebalance => Ok(GroupStateKind::CompletingRebalance),
        fb::GroupStateKindFb::Stable => Ok(GroupStateKind::Stable),
        fb::GroupStateKindFb::Dead => Ok(GroupStateKind::Dead),
        _ => Err(invalid("unknown GroupStateKindFb")),
    }
}

pub(in super::super) fn encode_coord_token<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    t: &CoordinatorToken,
) -> WIPOffset<fb::CoordinatorTokenFb<'a>> {
    let group_id = fbb.create_string(&t.group_id);
    let peer = encode_peer(fbb, t.peer);
    fb::CoordinatorTokenFb::create(
        fbb,
        &fb::CoordinatorTokenFbArgs {
            group_id: Some(group_id),
            peer: Some(peer),
            coordinator_epoch: t.coordinator_epoch,
        },
    )
}

pub(in super::super) fn decode_coord_token(
    t: fb::CoordinatorTokenFb<'_>,
) -> Result<CoordinatorToken> {
    Ok(CoordinatorToken {
        group_id: t
            .group_id()
            .ok_or_else(|| invalid("missing CoordinatorTokenFb.group_id"))?
            .to_owned(),
        peer: decode_peer(
            t.peer()
                .ok_or_else(|| invalid("missing CoordinatorTokenFb.peer"))?,
        ),
        coordinator_epoch: t.coordinator_epoch(),
    })
}

pub(in super::super) fn encode_group_manifest<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    m: &GroupPayloadManifest,
) -> WIPOffset<fb::GroupPayloadManifestFb<'a>> {
    let upload_id = encode_uuid(fbb, &m.upload_id);
    let sha256 = fbb.create_vector(&m.sha256);
    fb::GroupPayloadManifestFb::create(
        fbb,
        &fb::GroupPayloadManifestFbArgs {
            upload_id: Some(upload_id),
            format: m.format,
            total_bytes: m.total_bytes,
            chunk_count: m.chunk_count,
            sha256: Some(sha256),
        },
    )
}

pub(in super::super) fn decode_group_manifest(
    m: fb::GroupPayloadManifestFb<'_>,
) -> Result<GroupPayloadManifest> {
    let sha_slice = m.sha256().map_or(&[][..], |v| v.bytes());
    let sha256: [u8; 32] = sha_slice
        .try_into()
        .map_err(|_| invalid("GroupPayloadManifestFb.sha256 must be 32 bytes"))?;
    Ok(GroupPayloadManifest {
        upload_id: decode_uuid(m.upload_id())?,
        format: m.format(),
        total_bytes: m.total_bytes(),
        chunk_count: m.chunk_count(),
        sha256,
    })
}

pub(in super::super) fn encode_group_header<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    h: &GroupHeader,
) -> WIPOffset<fb::GroupHeaderFb<'a>> {
    let group_id = fbb.create_string(&h.group_id);
    let protocol_type = fbb.create_string(&h.protocol_type);
    let protocol_name = fbb.create_string(&h.protocol_name);
    let leader_id = fbb.create_string(&h.leader_id);
    let manifest = h.manifest.as_ref().map(|m| encode_group_manifest(fbb, m));
    fb::GroupHeaderFb::create(
        fbb,
        &fb::GroupHeaderFbArgs {
            group_id: Some(group_id),
            state: encode_group_state(h.state),
            generation_id: h.generation_id,
            protocol_type: Some(protocol_type),
            protocol_name: Some(protocol_name),
            leader_id: Some(leader_id),
            manifest,
        },
    )
}

pub(in super::super) fn decode_group_header(h: fb::GroupHeaderFb<'_>) -> Result<GroupHeader> {
    Ok(GroupHeader {
        group_id: h
            .group_id()
            .ok_or_else(|| invalid("missing GroupHeaderFb.group_id"))?
            .to_owned(),
        state: decode_group_state(h.state())?,
        generation_id: h.generation_id(),
        protocol_type: h.protocol_type().unwrap_or_default().to_owned(),
        protocol_name: h.protocol_name().unwrap_or_default().to_owned(),
        leader_id: h.leader_id().unwrap_or_default().to_owned(),
        manifest: h.manifest().map(decode_group_manifest).transpose()?,
    })
}

pub(in super::super) fn encode_group_member<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    m: &GroupMemberDescriptor,
) -> WIPOffset<fb::GroupMemberDescriptorFb<'a>> {
    let member_id = fbb.create_string(&m.member_id);
    let group_instance_id = m.group_instance_id.as_deref().map(|s| fbb.create_string(s));
    let client_id = fbb.create_string(&m.client_id);
    let client_host = fbb.create_string(&m.client_host);
    fb::GroupMemberDescriptorFb::create(
        fbb,
        &fb::GroupMemberDescriptorFbArgs {
            member_id: Some(member_id),
            group_instance_id,
            client_id: Some(client_id),
            client_host: Some(client_host),
            session_timeout_ms: m.session_timeout_ms,
            rebalance_timeout_ms: m.rebalance_timeout_ms,
            sub_meta_present: m.sub_meta_present,
            sub_meta_offset: m.sub_meta_offset,
            sub_meta_len: m.sub_meta_len,
            assignment_present: m.assignment_present,
            assignment_offset: m.assignment_offset,
            assignment_len: m.assignment_len,
        },
    )
}

pub(in super::super) fn decode_group_member(
    m: fb::GroupMemberDescriptorFb<'_>,
) -> Result<GroupMemberDescriptor> {
    Ok(GroupMemberDescriptor {
        member_id: m
            .member_id()
            .ok_or_else(|| invalid("missing GroupMemberDescriptorFb.member_id"))?
            .to_owned(),
        group_instance_id: m.group_instance_id().map(str::to_owned),
        client_id: m.client_id().unwrap_or_default().to_owned(),
        client_host: m.client_host().unwrap_or_default().to_owned(),
        session_timeout_ms: m.session_timeout_ms(),
        rebalance_timeout_ms: m.rebalance_timeout_ms(),
        sub_meta_present: m.sub_meta_present(),
        sub_meta_offset: m.sub_meta_offset(),
        sub_meta_len: m.sub_meta_len(),
        assignment_present: m.assignment_present(),
        assignment_offset: m.assignment_offset(),
        assignment_len: m.assignment_len(),
    })
}

pub(in super::super) fn encode_retired_group_upload<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    u: &RetiredGroupUpload,
) -> WIPOffset<fb::RetiredGroupUploadFb<'a>> {
    let upload_id = encode_uuid(fbb, &u.upload_id);
    let group_id = fbb.create_string(&u.group_id);
    fb::RetiredGroupUploadFb::create(
        fbb,
        &fb::RetiredGroupUploadFbArgs {
            upload_id: Some(upload_id),
            group_id: Some(group_id),
            retired_at_ms: u.retired_at_ms,
            eligible_after_ms: u.eligible_after_ms,
        },
    )
}

pub(in super::super) fn decode_retired_group_upload(
    u: fb::RetiredGroupUploadFb<'_>,
) -> Result<RetiredGroupUpload> {
    Ok(RetiredGroupUpload {
        upload_id: decode_uuid(u.upload_id())?,
        group_id: u
            .group_id()
            .ok_or_else(|| invalid("missing RetiredGroupUploadFb.group_id"))?
            .to_owned(),
        retired_at_ms: u.retired_at_ms(),
        eligible_after_ms: u.eligible_after_ms(),
    })
}

pub(in super::super) fn encode_listed_group<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    g: &ListedGroupEntry,
) -> WIPOffset<fb::ListedGroupEntryFb<'a>> {
    let group_id = fbb.create_string(&g.group_id);
    let protocol_type = fbb.create_string(&g.protocol_type);
    fb::ListedGroupEntryFb::create(
        fbb,
        &fb::ListedGroupEntryFbArgs {
            group_id: Some(group_id),
            state: encode_group_state(g.state),
            protocol_type: Some(protocol_type),
        },
    )
}

pub(in super::super) fn decode_listed_group(
    g: fb::ListedGroupEntryFb<'_>,
) -> Result<ListedGroupEntry> {
    Ok(ListedGroupEntry {
        group_id: g
            .group_id()
            .ok_or_else(|| invalid("missing ListedGroupEntryFb.group_id"))?
            .to_owned(),
        state: decode_group_state(g.state())?,
        protocol_type: g.protocol_type().unwrap_or_default().to_owned(),
    })
}

pub(in super::super) fn encode_offset_commit_item<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    e: &OffsetCommitItem,
) -> WIPOffset<fb::OffsetCommitItemFb<'a>> {
    let topic_id = encode_uuid(fbb, &e.topic_id);
    let metadata = fbb.create_string(&e.metadata);
    fb::OffsetCommitItemFb::create(
        fbb,
        &fb::OffsetCommitItemFbArgs {
            topic_id: Some(topic_id),
            partition: e.partition,
            offset: e.offset,
            leader_epoch: e.leader_epoch,
            metadata: Some(metadata),
        },
    )
}

pub(in super::super) fn decode_offset_commit_item(
    e: fb::OffsetCommitItemFb<'_>,
) -> Result<OffsetCommitItem> {
    Ok(OffsetCommitItem {
        topic_id: decode_uuid(e.topic_id())?,
        partition: e.partition(),
        offset: e.offset(),
        leader_epoch: e.leader_epoch(),
        metadata: e.metadata().unwrap_or_default().to_owned(),
    })
}

pub(in super::super) fn encode_offset_item_status(s: OffsetItemStatus) -> fb::OffsetItemStatusKind {
    match s {
        OffsetItemStatus::Ok => fb::OffsetItemStatusKind::Ok,
        OffsetItemStatus::UnknownTopicOrPartition => {
            fb::OffsetItemStatusKind::UnknownTopicOrPartition
        }
    }
}

pub(in super::super) fn decode_offset_item_status(
    s: fb::OffsetItemStatusKind,
) -> Result<OffsetItemStatus> {
    match s {
        fb::OffsetItemStatusKind::Ok => Ok(OffsetItemStatus::Ok),
        fb::OffsetItemStatusKind::UnknownTopicOrPartition => {
            Ok(OffsetItemStatus::UnknownTopicOrPartition)
        }
        _ => Err(invalid("unknown OffsetItemStatusKind")),
    }
}

pub(in super::super) fn encode_offset_fetch_req_topic<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    t: &OffsetFetchRequestTopic,
) -> WIPOffset<fb::OffsetFetchReqTopicFb<'a>> {
    let topic_name = fbb.create_string(&t.topic_name);
    let partitions = fbb.create_vector(&t.partitions);
    fb::OffsetFetchReqTopicFb::create(
        fbb,
        &fb::OffsetFetchReqTopicFbArgs {
            topic_name: Some(topic_name),
            partitions: Some(partitions),
        },
    )
}

pub(in super::super) fn decode_offset_fetch_req_topic(
    t: fb::OffsetFetchReqTopicFb<'_>,
) -> Result<OffsetFetchRequestTopic> {
    Ok(OffsetFetchRequestTopic {
        topic_name: t
            .topic_name()
            .ok_or_else(|| invalid("missing OffsetFetchReqTopicFb.topic_name"))?
            .to_owned(),
        partitions: t
            .partitions()
            .map(|v| v.iter().collect())
            .unwrap_or_default(),
    })
}

pub(in super::super) fn encode_fetched_offset<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &FetchedOffsetRecord,
) -> WIPOffset<fb::FetchedOffsetRecordFb<'a>> {
    let topic_name = fbb.create_string(&r.topic_name);
    let topic_id = r.topic_id.as_ref().map(|u| encode_uuid(fbb, u));
    let metadata = r.metadata.as_deref().map(|s| fbb.create_string(s));
    fb::FetchedOffsetRecordFb::create(
        fbb,
        &fb::FetchedOffsetRecordFbArgs {
            topic_name: Some(topic_name),
            topic_id,
            partition: r.partition,
            offset: r.offset,
            leader_epoch: r.leader_epoch,
            metadata,
        },
    )
}

pub(in super::super) fn decode_fetched_offset(
    r: fb::FetchedOffsetRecordFb<'_>,
) -> Result<FetchedOffsetRecord> {
    Ok(FetchedOffsetRecord {
        topic_name: r
            .topic_name()
            .ok_or_else(|| invalid("missing FetchedOffsetRecordFb.topic_name"))?
            .to_owned(),
        topic_id: decode_opt_uuid(r.topic_id())?,
        partition: r.partition(),
        offset: r.offset(),
        leader_epoch: r.leader_epoch(),
        metadata: r.metadata().map(str::to_owned),
    })
}

pub(in super::super) fn encode_pending_route_cleanup<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    e: &PendingRouteCleanup,
) -> WIPOffset<fb::PendingRouteCleanupFb<'a>> {
    let peer = encode_peer(fbb, e.peer);
    fb::PendingRouteCleanupFb::create(
        fbb,
        &fb::PendingRouteCleanupFbArgs {
            peer: Some(peer),
            died_at_ms: e.died_at_ms,
        },
    )
}

pub(in super::super) fn decode_pending_route_cleanup(
    e: fb::PendingRouteCleanupFb<'_>,
) -> Result<PendingRouteCleanup> {
    Ok(PendingRouteCleanup {
        peer: decode_peer(
            e.peer()
                .ok_or_else(|| invalid("missing PendingRouteCleanupFb.peer"))?,
        ),
        died_at_ms: e.died_at_ms(),
    })
}

fn decode_sha256(v: Option<flatbuffers::Vector<'_, u8>>) -> Result<[u8; 32]> {
    let bytes = v.ok_or_else(|| invalid("missing sha256"))?.bytes();
    bytes
        .try_into()
        .map_err(|_| invalid("sha256 must be 32 bytes"))
}

pub(in super::super) fn encode_begin_version<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &BeginVersionRequest,
) -> WIPOffset<fb::BeginVersionReqFb<'a>> {
    let topic_id = encode_uuid(fbb, &r.topic_id);
    let operation_id = encode_uuid(fbb, &r.operation_id);
    let default_filter = fbb.create_string(&r.default_filter);
    fb::BeginVersionReqFb::create(
        fbb,
        &fb::BeginVersionReqFbArgs {
            topic_id: Some(topic_id),
            base_version: r.base_version,
            expected_records: r.expected_records,
            expected_bytes: r.expected_bytes,
            operation_id: Some(operation_id),
            is_create: r.is_create,
            default_filter: Some(default_filter),
        },
    )
}

pub(in super::super) fn decode_begin_version(
    r: fb::BeginVersionReqFb<'_>,
) -> Result<BeginVersionRequest> {
    Ok(BeginVersionRequest {
        topic_id: decode_uuid(r.topic_id())?,
        base_version: r.base_version(),
        expected_records: r.expected_records(),
        expected_bytes: r.expected_bytes(),
        operation_id: decode_uuid(r.operation_id())?,
        is_create: r.is_create(),
        default_filter: r.default_filter().unwrap_or("").to_owned(),
    })
}

pub(in super::super) fn encode_put_part<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &PutPartRequest,
) -> WIPOffset<fb::PutPartReqFb<'a>> {
    let topic_id = encode_uuid(fbb, &r.topic_id);
    let payload_sha256 = fbb.create_vector(&r.payload_sha256);
    let filter_offsets: Vec<_> = r.filters.iter().map(|s| fbb.create_string(s)).collect();
    let filters = fbb.create_vector(&filter_offsets);
    fb::PutPartReqFb::create(
        fbb,
        &fb::PutPartReqFbArgs {
            topic_id: Some(topic_id),
            staged_version: r.staged_version,
            ordinal: r.ordinal,
            records_in_part: r.records_in_part,
            payload_sha256: Some(payload_sha256),
            filters: Some(filters),
        },
    )
}

pub(in super::super) fn decode_put_part(r: fb::PutPartReqFb<'_>) -> Result<PutPartRequest> {
    let filters = match r.filters() {
        Some(v) => v.iter().map(str::to_owned).collect(),
        None => Vec::new(),
    };
    Ok(PutPartRequest {
        topic_id: decode_uuid(r.topic_id())?,
        staged_version: r.staged_version(),
        ordinal: r.ordinal(),
        records_in_part: r.records_in_part(),
        payload_sha256: decode_sha256(r.payload_sha256())?,
        filters,
    })
}

pub(in super::super) fn encode_commit_version<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &CommitVersionRequest,
) -> WIPOffset<fb::CommitVersionReqFb<'a>> {
    let topic_id = encode_uuid(fbb, &r.topic_id);
    let total_sha256 = fbb.create_vector(&r.total_sha256);
    fb::CommitVersionReqFb::create(
        fbb,
        &fb::CommitVersionReqFbArgs {
            topic_id: Some(topic_id),
            staged_version: r.staged_version,
            base_version: r.base_version,
            total_sha256: Some(total_sha256),
        },
    )
}

pub(in super::super) fn decode_commit_version(
    r: fb::CommitVersionReqFb<'_>,
) -> Result<CommitVersionRequest> {
    Ok(CommitVersionRequest {
        topic_id: decode_uuid(r.topic_id())?,
        staged_version: r.staged_version(),
        base_version: r.base_version(),
        total_sha256: decode_sha256(r.total_sha256())?,
    })
}

pub(in super::super) fn encode_abort_version<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &AbortVersionRequest,
) -> WIPOffset<fb::AbortVersionReqFb<'a>> {
    let topic_id = encode_uuid(fbb, &r.topic_id);
    fb::AbortVersionReqFb::create(
        fbb,
        &fb::AbortVersionReqFbArgs {
            topic_id: Some(topic_id),
            staged_version: r.staged_version,
        },
    )
}

pub(in super::super) fn decode_abort_version(
    r: fb::AbortVersionReqFb<'_>,
) -> Result<AbortVersionRequest> {
    Ok(AbortVersionRequest {
        topic_id: decode_uuid(r.topic_id())?,
        staged_version: r.staged_version(),
    })
}

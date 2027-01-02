//! Boundary validation for PM broker metadata DTOs, policy, and requests.

use super::{
    BrokerAdvertisement, BrokerCall, BrokerCaller, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerPolicy, BrokerQuery, MAX_BROKER_BLOB_CHUNK_BYTES,
    MAX_DEATH_GC_CANDIDATES, Peer, TopicSpec,
};

pub const MAX_CLUSTER_NAME_BYTES: usize = 128;
pub const MAX_HOST_BYTES: usize = 256;
pub const MAX_PS_ENDPOINT_BYTES: usize = 256;
pub const MAX_RACK_BYTES: usize = 128;
pub const MAX_TOPIC_NAME_BYTES: usize = 249;
pub const MAX_FILTER_BYTES: usize = 512;
pub const MAX_SHARE_GROUP_BYTES: usize = 255;
pub const MAX_GROUP_ID_BYTES: usize = 255;
pub const MAX_MEMBER_ID_BYTES: usize = 255;
pub const MAX_PROTOCOL_NAME_BYTES: usize = 128;
pub const MAX_OFFSET_METADATA_BYTES: usize = 1024;
pub const MAX_ATG_SEGMENT_BYTES: usize = 512;
pub const MAX_ATG_PATTERN_BYTES: usize = 512;

fn invalid(msg: impl Into<String>) -> BrokerError {
    BrokerError::Invalid {
        message: msg.into(),
    }
}

fn check_str(
    field: &str,
    value: &str,
    max_bytes: usize,
    allow_empty: bool,
) -> Result<(), BrokerError> {
    if !allow_empty && value.is_empty() {
        return Err(invalid(format!("{field} must be non-empty")));
    }
    if value.len() > max_bytes {
        return Err(invalid(format!(
            "{field} exceeds {max_bytes} bytes (got {})",
            value.len()
        )));
    }
    if value.as_bytes().contains(&0) {
        return Err(invalid(format!("{field} cannot contain NUL")));
    }
    Ok(())
}

/// Validate a `Peer` token (positive `broker_id`, nonzero `incarnation_id`).
pub fn validate_peer(peer: Peer) -> Result<(), BrokerError> {
    if peer.broker_id <= 0 {
        return Err(invalid("broker_id must be positive"));
    }
    if peer.incarnation_id == 0 {
        return Err(invalid("incarnation_id must be nonzero"));
    }
    Ok(())
}

/// Validate `BrokerPolicy` persisted at fresh PM initialization.
pub fn validate_policy(policy: &BrokerPolicy) -> Result<(), BrokerError> {
    if !(1_000..=300_000).contains(&policy.broker_ttl_ms) {
        return Err(invalid("broker_ttl_ms must be in 1000..=300000"));
    }
    if policy.atg_generalize_thresholds.is_empty() || policy.atg_generalize_thresholds.len() > 64 {
        return Err(invalid(
            "atg_generalize_thresholds must have 1..=64 entries",
        ));
    }
    if policy.max_clock_error_ms.saturating_mul(2) >= policy.broker_ttl_ms {
        return Err(invalid(
            "2 * max_clock_error_ms must be strictly less than broker_ttl_ms",
        ));
    }
    if policy.offload_dev_rf > 2 {
        return Err(invalid("offload_dev_rf must be 0, 1, or 2"));
    }
    if policy.mqtt_routes_buckets == 0 || policy.kafka_group_payloads_buckets == 0 {
        return Err(invalid("offload table bucket counts must be positive"));
    }
    for (name, id) in [
        ("mqtt_routes_table_id", policy.mqtt_routes_table_id),
        (
            "kafka_group_payloads_table_id",
            policy.kafka_group_payloads_table_id,
        ),
    ] {
        if id == 0 || id == 1 || id == 20 {
            return Err(invalid(format!(
                "{name} ({id}) must be nonzero and distinct from MQTT state table (1) and SQS table (20)"
            )));
        }
    }
    if policy.mqtt_routes_table_id == policy.kafka_group_payloads_table_id {
        return Err(invalid(
            "mqtt_routes_table_id and kafka_group_payloads_table_id must be distinct",
        ));
    }
    Ok(())
}

/// Validate broker heartbeat timing against PM policy before taking over a configured ID:
/// `interval + renewal_budget + 2 * max_clock_error < TTL`.
pub fn validate_heartbeat_timing(
    heartbeat_interval_ms: u64,
    renewal_budget_ms: u64,
    policy: &BrokerPolicy,
) -> Result<(), BrokerError> {
    validate_policy(policy)?;
    if heartbeat_interval_ms == 0 {
        return Err(invalid("heartbeat_interval_ms must be nonzero"));
    }
    let required = heartbeat_interval_ms
        .saturating_add(renewal_budget_ms)
        .saturating_add(policy.max_clock_error_ms.saturating_mul(2));
    if required >= policy.broker_ttl_ms {
        return Err(invalid(format!(
            "heartbeat_interval_ms ({heartbeat_interval_ms}) + renewal_budget_ms ({renewal_budget_ms}) + 2*max_clock_error_ms ({}) must be < broker_ttl_ms ({})",
            policy.max_clock_error_ms.saturating_mul(2),
            policy.broker_ttl_ms
        )));
    }
    Ok(())
}

/// Validate a broker's advertised network endpoints and capabilities.
pub fn validate_advertisement(adv: &BrokerAdvertisement) -> Result<(), BrokerError> {
    check_str("host", &adv.host, MAX_HOST_BYTES, false)?;
    check_str("ps_endpoint", &adv.ps_endpoint, MAX_PS_ENDPOINT_BYTES, true)?;
    check_str("rack", &adv.rack, MAX_RACK_BYTES, true)?;
    Ok(())
}

/// Validate a `TopicSpec` submitted to `BeginTopic`.
pub fn validate_topic_spec(spec: &TopicSpec) -> Result<(), BrokerError> {
    check_str("topic_name", &spec.name, MAX_TOPIC_NAME_BYTES, false)?;
    if spec.num_partitions <= 0 {
        return Err(invalid("num_partitions must be >= 1"));
    }
    if spec.replication_factor <= 0 {
        return Err(invalid("replication_factor must be >= 1"));
    }
    if spec.max_message_bytes <= 0 {
        return Err(invalid("max_message_bytes must be >= 1"));
    }
    check_str(
        "default_filter",
        &spec.default_filter,
        MAX_FILTER_BYTES,
        false,
    )?;
    for f in &spec.initial_custom_filters {
        check_str("custom_filter", f, MAX_FILTER_BYTES, false)?;
    }
    if spec.staged_bindings_gen.is_some() && !spec.initial_custom_filters.is_empty() {
        return Err(invalid(
            "cannot combine staged_bindings_gen with inline initial_custom_filters",
        ));
    }
    Ok(())
}

/// Validate cluster name and `BrokerCall` fields before dispatch or proposal.
pub fn validate_broker_call(cluster: &str, call: &BrokerCall) -> Result<(), BrokerError> {
    check_str("cluster", cluster, MAX_CLUSTER_NAME_BYTES, false)?;
    match call {
        BrokerCall::Query(q) => validate_query(q),
        BrokerCall::Mutate(m) => validate_mutate(m),
    }
}

fn validate_query(q: &BrokerQuery) -> Result<(), BrokerError> {
    match q {
        BrokerQuery::GetBrokerPolicy
        | BrokerQuery::ListLive { .. }
        | BrokerQuery::ClusterNow
        | BrokerQuery::ListTopics { .. }
        | BrokerQuery::ListPendingTopics { .. }
        | BrokerQuery::ListBindings { .. }
        | BrokerQuery::ReadAtgPage { .. }
        | BrokerQuery::ListPendingAtgStreams { .. }
        | BrokerQuery::ListGroups { .. } => Ok(()),
        BrokerQuery::GetRegistration { broker_id } => {
            if *broker_id <= 0 {
                return Err(invalid("broker_id must be positive"));
            }
            Ok(())
        }
        BrokerQuery::LookupBoot { boot_id } => {
            if boot_id.is_nil() {
                return Err(invalid("boot_id must be non-nil"));
            }
            Ok(())
        }
        BrokerQuery::CheckRegistration { peer } | BrokerQuery::DeathAndNow { target: peer } => {
            validate_peer(*peer)
        }
        BrokerQuery::ListDeathCandidates { limit, .. } => {
            if *limit == 0 || *limit as usize > MAX_DEATH_GC_CANDIDATES {
                return Err(invalid(format!(
                    "limit must be in 1..={MAX_DEATH_GC_CANDIDATES}"
                )));
            }
            Ok(())
        }
        BrokerQuery::GetTopic { key } => match key {
            super::TopicLookupKey::Name(name) => {
                check_str("topic_name", name, MAX_TOPIC_NAME_BYTES, false)
            }
            super::TopicLookupKey::Id(id) => {
                if id.is_nil() {
                    return Err(invalid("topic_id must be non-nil"));
                }
                Ok(())
            }
        },
        BrokerQuery::GetTopicWork { topic_id } => {
            if topic_id.is_nil() {
                return Err(invalid("topic_id must be non-nil"));
            }
            Ok(())
        }
        BrokerQuery::ReadGroup { group_id, .. } | BrokerQuery::DescribeGroup { group_id, .. } => {
            if group_id.is_empty() {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", group_id, MAX_GROUP_ID_BYTES, false)
        }
        BrokerQuery::FetchOffsets {
            group_id,
            requested,
            ..
        } => {
            if group_id.is_empty() {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", group_id, MAX_GROUP_ID_BYTES, false)?;
            if let Some(topics) = requested {
                for t in topics {
                    check_str("topic_name", &t.topic_name, MAX_TOPIC_NAME_BYTES, false)?;
                }
            }
            Ok(())
        }
        BrokerQuery::ListPendingRouteCleanups { .. }
        | BrokerQuery::ListRetiredGroupUploads { .. } => Ok(()),
        BrokerQuery::ReadBlobChunk(req) => {
            if req.owner_key.is_empty() || req.version == 0 {
                return Err(invalid("invalid blob chunk request"));
            }
            Ok(())
        }
    }
}

fn validate_mutate(req: &BrokerMutateRequest) -> Result<(), BrokerError> {
    if req.request_id.is_nil() {
        return Err(invalid("request_id must be non-nil"));
    }
    if req.valid_until_ms == 0 {
        return Err(invalid("valid_until_ms must be nonzero"));
    }
    match (&req.caller, &req.op) {
        (BrokerCaller::Boot(boot_id), BrokerMutation::Register { .. }) => {
            if boot_id.is_nil() {
                return Err(invalid("boot_id must be non-nil"));
            }
        }
        (BrokerCaller::Registered(peer), op) if !matches!(op, BrokerMutation::Register { .. }) => {
            validate_peer(*peer)?;
        }
        _ => {
            return Err(invalid("caller kind does not match mutation operation"));
        }
    }

    match &req.op {
        BrokerMutation::Register {
            requested_id,
            observed_peer,
            incarnation_id,
            advertisement,
        } => {
            if *incarnation_id == 0 {
                return Err(invalid("incarnation_id must be nonzero"));
            }
            if let Some(id) = requested_id
                && *id <= 0
            {
                return Err(invalid("requested_id must be positive"));
            }
            if let Some(p) = observed_peer {
                validate_peer(*p)?;
            }
            validate_advertisement(advertisement)
        }
        BrokerMutation::Renew { seq } => {
            if *seq == 0 {
                return Err(invalid("renewal seq must be nonzero"));
            }
            Ok(())
        }
        BrokerMutation::Stop | BrokerMutation::ReserveProducerBlock => Ok(()),
        BrokerMutation::ConfirmExpired { target } => validate_peer(*target),
        BrokerMutation::CollectDeaths { candidates } => {
            if candidates.is_empty() || candidates.len() > MAX_DEATH_GC_CANDIDATES {
                return Err(invalid(format!(
                    "candidates length must be in 1..={MAX_DEATH_GC_CANDIDATES}"
                )));
            }
            for c in candidates {
                validate_peer(Peer {
                    broker_id: c.broker_id,
                    incarnation_id: c.incarnation_id,
                })?;
            }
            Ok(())
        }
        BrokerMutation::BeginTopic {
            op_id,
            topic_id,
            spec,
        } => {
            if op_id.is_nil() || topic_id.is_nil() {
                return Err(invalid("op_id and topic_id must be non-nil"));
            }
            validate_topic_spec(spec)
        }
        BrokerMutation::RecordPartition {
            op_id,
            topic_id,
            partition_idx,
            stream_id,
        } => {
            if op_id.is_nil() || topic_id.is_nil() || *partition_idx < 0 || *stream_id == 0 {
                return Err(invalid("invalid RecordPartition parameters"));
            }
            Ok(())
        }
        BrokerMutation::PublishTopic {
            op_id,
            topic_id,
            bindings_gen,
        } => {
            if op_id.is_nil() || topic_id.is_nil() || *bindings_gen == 0 {
                return Err(invalid("invalid PublishTopic parameters"));
            }
            Ok(())
        }
        BrokerMutation::ChangeBindings {
            topic_id, change, ..
        } => {
            if topic_id.is_nil() {
                return Err(invalid("topic_id must be non-nil"));
            }
            match change {
                super::BindingChange::Set(v)
                | super::BindingChange::Add(v)
                | super::BindingChange::Subtract(v) => {
                    for f in v {
                        check_str("topic_filter", f, MAX_FILTER_BYTES, false)?;
                    }
                    Ok(())
                }
                super::BindingChange::Clear => Ok(()),
                super::BindingChange::CommitStaged { bindings_gen } => {
                    if *bindings_gen == 0 {
                        return Err(invalid("bindings_gen must be nonzero"));
                    }
                    Ok(())
                }
            }
        }
        BrokerMutation::SetPartitionStrategy {
            topic_id, strategy, ..
        } => {
            if topic_id.is_nil() || *strategy > 2 {
                return Err(invalid("invalid SetPartitionStrategy parameters"));
            }
            Ok(())
        }
        BrokerMutation::AbortTopic {
            op_id, topic_id, ..
        }
        | BrokerMutation::BeginDelete {
            op_id, topic_id, ..
        }
        | BrokerMutation::PurgeTopicPage {
            op_id, topic_id, ..
        }
        | BrokerMutation::FinishDelete { op_id, topic_id } => {
            if op_id.is_nil() || topic_id.is_nil() {
                return Err(invalid("op_id and topic_id must be non-nil"));
            }
            Ok(())
        }
        BrokerMutation::RecordCreatesClosed {
            op_id,
            topic_id,
            token,
        } => {
            if op_id.is_nil()
                || topic_id.is_nil()
                || token.namespace_id.is_nil()
                || token.provision_seq == 0
            {
                return Err(invalid("invalid RecordCreatesClosed parameters"));
            }
            Ok(())
        }
        BrokerMutation::RecordStreamRemoved {
            op_id,
            topic_id,
            partition_idx,
            ..
        } => {
            if op_id.is_nil() || topic_id.is_nil() || *partition_idx < 0 {
                return Err(invalid("invalid RecordStreamRemoved parameters"));
            }
            Ok(())
        }
        BrokerMutation::StepAtg {
            parent_node_id,
            segment,
            ..
        } => {
            if *parent_node_id == 0 {
                return Err(invalid("parent_node_id must be nonzero"));
            }
            // Empty segments are legal in MQTT topics (e.g. "/a" or "a//b").
            check_str("segment", segment, MAX_ATG_SEGMENT_BYTES, true)
        }
        BrokerMutation::BeginAtgStream {
            parent_node_id,
            route_hash,
            route_pattern,
            spec,
        } => {
            if *parent_node_id == 0 || *route_hash == 0 || spec.replication_factor == 0 {
                return Err(invalid("invalid BeginAtgStream parameters"));
            }
            check_str("route_pattern", route_pattern, MAX_ATG_PATTERN_BYTES, false)
        }
        BrokerMutation::PublishAtgStream {
            parent_node_id,
            route_hash,
            stream_id,
        } => {
            if *parent_node_id == 0 || *route_hash == 0 || *stream_id == 0 {
                return Err(invalid("invalid PublishAtgStream parameters"));
            }
            Ok(())
        }
        BrokerMutation::AcquireGroup { group_id, .. } => {
            if group_id.is_empty() {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", group_id, MAX_GROUP_ID_BYTES, false)
        }
        BrokerMutation::BeginGroupUpload {
            token,
            persist_seq,
            upload_id,
            ..
        } => {
            if token.group_id.is_empty() {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", &token.group_id, MAX_GROUP_ID_BYTES, false)?;
            validate_peer(token.peer)?;
            if token.coordinator_epoch == 0 {
                return Err(invalid("coordinator_epoch must be nonzero"));
            }
            if *persist_seq == 0 {
                return Err(invalid("persist_seq must be nonzero"));
            }
            if upload_id.is_nil() {
                return Err(invalid("upload_id must be non-nil"));
            }
            Ok(())
        }
        BrokerMutation::AbortGroupUpload { token, upload_id } => {
            if token.group_id.is_empty() {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", &token.group_id, MAX_GROUP_ID_BYTES, false)?;
            validate_peer(token.peer)?;
            if token.coordinator_epoch == 0 {
                return Err(invalid("coordinator_epoch must be nonzero"));
            }
            if upload_id.is_nil() {
                return Err(invalid("upload_id must be non-nil"));
            }
            Ok(())
        }
        BrokerMutation::PutGroupSnapshot {
            token,
            persist_seq,
            header,
            members,
            ..
        } => {
            if token.group_id.is_empty() || token.group_id != header.group_id {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", &token.group_id, MAX_GROUP_ID_BYTES, false)?;
            validate_peer(token.peer)?;
            if token.coordinator_epoch == 0 {
                return Err(invalid("coordinator_epoch must be nonzero"));
            }
            if *persist_seq == 0 {
                return Err(invalid("persist_seq must be nonzero"));
            }
            check_str(
                "protocol_type",
                &header.protocol_type,
                MAX_PROTOCOL_NAME_BYTES,
                true,
            )?;
            check_str(
                "protocol_name",
                &header.protocol_name,
                MAX_PROTOCOL_NAME_BYTES,
                true,
            )?;
            check_str("leader_id", &header.leader_id, MAX_MEMBER_ID_BYTES, true)?;
            let total_bytes = match &header.manifest {
                Some(manifest) => {
                    if manifest.upload_id.is_nil() {
                        return Err(invalid("manifest upload_id must be non-nil"));
                    }
                    if manifest.format != super::GROUP_PAYLOAD_FORMAT_V1 {
                        return Err(invalid("unsupported group payload manifest format"));
                    }
                    if manifest.total_bytes == 0 || manifest.chunk_count == 0 {
                        return Err(invalid(
                            "non-empty manifest requires positive total_bytes and chunk_count",
                        ));
                    }
                    manifest.total_bytes
                }
                None => 0,
            };
            for m in members {
                check_str("member_id", &m.member_id, MAX_MEMBER_ID_BYTES, false)?;
                if let Some(inst) = &m.group_instance_id {
                    check_str("group_instance_id", inst, MAX_MEMBER_ID_BYTES, false)?;
                }
                if !m.sub_meta_present && (m.sub_meta_offset != 0 || m.sub_meta_len != 0) {
                    return Err(invalid(
                        "absent subscription_meta must have zero offset/len",
                    ));
                }
                if !m.assignment_present && (m.assignment_offset != 0 || m.assignment_len != 0) {
                    return Err(invalid("absent assignment must have zero offset/len"));
                }
                if m.sub_meta_len > 0 {
                    let end = m
                        .sub_meta_offset
                        .checked_add(u64::from(m.sub_meta_len))
                        .ok_or_else(|| invalid("sub_meta range overflow"))?;
                    if end > total_bytes {
                        return Err(invalid("sub_meta range exceeds manifest total_bytes"));
                    }
                }
                if m.assignment_len > 0 {
                    let end = m
                        .assignment_offset
                        .checked_add(u64::from(m.assignment_len))
                        .ok_or_else(|| invalid("assignment range overflow"))?;
                    if end > total_bytes {
                        return Err(invalid("assignment range exceeds manifest total_bytes"));
                    }
                }
            }
            Ok(())
        }
        BrokerMutation::AckGroupUploadRetired { upload_id } => {
            if upload_id.is_nil() {
                return Err(invalid("upload_id must be non-nil"));
            }
            Ok(())
        }
        BrokerMutation::CommitOffsets {
            token,
            member_id,
            group_instance_id,
            entries,
            ..
        } => {
            if token.group_id.is_empty() {
                return Err(BrokerError::InvalidGroupId);
            }
            check_str("group_id", &token.group_id, MAX_GROUP_ID_BYTES, false)?;
            validate_peer(token.peer)?;
            if token.coordinator_epoch == 0 {
                return Err(invalid("coordinator_epoch must be nonzero"));
            }
            check_str("member_id", member_id, MAX_MEMBER_ID_BYTES, true)?;
            if let Some(inst) = group_instance_id {
                check_str("group_instance_id", inst, MAX_MEMBER_ID_BYTES, false)?;
            }
            for e in entries {
                if e.partition < 0 {
                    return Err(invalid("partition must be >= 0"));
                }
                check_str("metadata", &e.metadata, MAX_OFFSET_METADATA_BYTES, true)?;
            }
            Ok(())
        }
        BrokerMutation::RecordRoutesCleared { target, died_at_ms } => {
            validate_peer(*target)?;
            if *died_at_ms == 0 {
                return Err(invalid("died_at_ms must be nonzero"));
            }
            Ok(())
        }
        BrokerMutation::BeginVersion(r) => {
            if r.owner_key.is_empty() {
                return Err(invalid("BeginVersion owner_key must be nonempty"));
            }
            match r.kind {
                super::StagingKind::TopicBindings => {
                    if r.owner_key.len() != 16 {
                        return Err(invalid(
                            "TopicBindings owner_key must be 16-byte topic UUID",
                        ));
                    }
                    if r.operation_id.is_none_or(|id| id.is_nil()) {
                        return Err(invalid(
                            "TopicBindings BeginVersion requires non-nil operation_id",
                        ));
                    }
                    if r.is_create && r.base_version != 0 {
                        return Err(invalid(
                            "TopicBindings create intent requires base_version == 0",
                        ));
                    }
                    let Some(def) = r.default_filter.as_deref() else {
                        return Err(invalid(
                            "TopicBindings BeginVersion requires default_filter",
                        ));
                    };
                    check_str("default_filter", def, MAX_FILTER_BYTES, false)?;
                }
                super::StagingKind::GroupSnapshot => {
                    if r.expected_bytes == 0 {
                        return Err(invalid("invalid BeginVersion parameters"));
                    }
                }
            }
            Ok(())
        }
        BrokerMutation::PutPart(r) => {
            if r.owner_key.is_empty() || r.staged_version == 0 {
                return Err(invalid("invalid PutPart parameters"));
            }
            if r.kind == super::StagingKind::TopicBindings {
                if r.filters.len() != r.records_in_part as usize {
                    return Err(invalid(
                        "TopicBindings PutPart records_in_part must match filters.len()",
                    ));
                }
                for f in &r.filters {
                    check_str("topic_filter", f, MAX_FILTER_BYTES, false)?;
                }
            } else if r.payload.len() > MAX_BROKER_BLOB_CHUNK_BYTES {
                return Err(invalid("PutPart payload exceeds chunk limit"));
            }
            Ok(())
        }
        BrokerMutation::CommitVersion(r) => {
            if r.owner_key.is_empty() || r.staged_version == 0 {
                return Err(invalid("invalid CommitVersion parameters"));
            }
            Ok(())
        }
        BrokerMutation::AbortVersion(r) => {
            if r.owner_key.is_empty() || r.staged_version == 0 {
                return Err(invalid("invalid AbortVersion parameters"));
            }
            Ok(())
        }
    }
}

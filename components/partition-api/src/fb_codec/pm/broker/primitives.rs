//! FlatBuffers primitive and domain DTO encoders/decoders for PM broker metadata.

use bytes::Bytes;
use flatbuffers::{FlatBufferBuilder, WIPOffset};

use crate::broker::{
    AbortVersionRequest, AtgBranchEntry, AtgBranchKind, AtgNamespaceRoot, AtgStreamSpec,
    AtgStreamState, BeginVersionRequest, BindingChange, BindingDestinationType, BindingRecord,
    BootStatus, BrokerAdvertisement, BrokerCaller, BrokerCursor, BrokerNodeRecord, BrokerNodeState,
    BrokerPolicy, CommitVersionRequest, CoordinatorToken, DeathCandidate, FetchedOffsetRecord,
    GroupHeader, GroupMemberRecord, GroupStateKind, ListedGroupEntry, OffsetCommitItem,
    OffsetFetchRequestTopic, OffsetItemStatus, OrdinaryRouteChange, Peer, PendingAtgStreamRecord,
    ProvisioningToken, PutPartRequest, ReadBlobChunkRequest, RegistrationStatus, SharedRouteChange,
    SharedRouteEntry, StagingKind, TopicDescriptor, TopicExtentPolicy, TopicLookupKey,
    TopicPartitionRecord, TopicSpec, TopicState, TopicWorkRecord,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_opt_uuid, decode_uuid, encode_uuid};
use crate::{Result, invalid};

pub(super) fn encode_peer<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    p: Peer,
) -> WIPOffset<fb::BrokerPeerFb<'a>> {
    fb::BrokerPeerFb::create(
        fbb,
        &fb::BrokerPeerFbArgs {
            broker_id: p.broker_id,
            incarnation_id: p.incarnation_id,
        },
    )
}

pub(super) fn decode_peer(p: fb::BrokerPeerFb<'_>) -> Peer {
    Peer {
        broker_id: p.broker_id(),
        incarnation_id: p.incarnation_id(),
    }
}

pub(super) fn encode_cursor<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: &BrokerCursor,
) -> WIPOffset<fb::BrokerCursorFb<'a>> {
    let key = fbb.create_vector(&c.exclusive_last_key);
    fb::BrokerCursorFb::create(
        fbb,
        &fb::BrokerCursorFbArgs {
            scope: c.scope,
            read_version: c.read_version,
            exclusive_last_key: Some(key),
        },
    )
}

pub(super) fn decode_cursor(c: fb::BrokerCursorFb<'_>) -> BrokerCursor {
    BrokerCursor {
        scope: c.scope(),
        read_version: c.read_version(),
        exclusive_last_key: Bytes::copy_from_slice(
            c.exclusive_last_key().map_or(&[][..], |v| v.bytes()),
        ),
    }
}

pub(super) fn encode_policy<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    p: &BrokerPolicy,
) -> WIPOffset<fb::BrokerPolicyFb<'a>> {
    let thresholds = fbb.create_vector(&p.atg_generalize_thresholds);
    fb::BrokerPolicyFb::create(
        fbb,
        &fb::BrokerPolicyFbArgs {
            broker_ttl_ms: p.broker_ttl_ms,
            atg_generalize_thresholds: Some(thresholds),
            max_clock_error_ms: p.max_clock_error_ms,
        },
    )
}

pub(super) fn decode_policy(p: fb::BrokerPolicyFb<'_>) -> BrokerPolicy {
    let thresholds = p
        .atg_generalize_thresholds()
        .map(|v| v.iter().collect())
        .unwrap_or_default();
    BrokerPolicy {
        broker_ttl_ms: p.broker_ttl_ms(),
        atg_generalize_thresholds: thresholds,
        max_clock_error_ms: p.max_clock_error_ms(),
    }
}

pub(super) fn encode_caller<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: BrokerCaller,
) -> WIPOffset<fb::BrokerCallerFb<'a>> {
    match c {
        BrokerCaller::Boot(boot_id) => {
            let boot = encode_uuid(fbb, &boot_id);
            fb::BrokerCallerFb::create(
                fbb,
                &fb::BrokerCallerFbArgs {
                    kind: fb::BrokerCallerKind::Boot,
                    boot_id: Some(boot),
                    peer: None,
                },
            )
        }
        BrokerCaller::Registered(peer) => {
            let p = encode_peer(fbb, peer);
            fb::BrokerCallerFb::create(
                fbb,
                &fb::BrokerCallerFbArgs {
                    kind: fb::BrokerCallerKind::Registered,
                    boot_id: None,
                    peer: Some(p),
                },
            )
        }
    }
}

pub(super) fn decode_caller(c: fb::BrokerCallerFb<'_>) -> Result<BrokerCaller> {
    match c.kind() {
        fb::BrokerCallerKind::Boot => Ok(BrokerCaller::Boot(decode_uuid(c.boot_id())?)),
        fb::BrokerCallerKind::Registered => {
            let p = c
                .peer()
                .ok_or_else(|| invalid("missing BrokerCallerFb.peer"))?;
            Ok(BrokerCaller::Registered(decode_peer(p)))
        }
        _ => Err(invalid("unknown BrokerCallerKind")),
    }
}

pub(super) fn encode_advertisement<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    a: &BrokerAdvertisement,
) -> WIPOffset<fb::BrokerAdvertisementFb<'a>> {
    let host = fbb.create_string(&a.host);
    let ps_endpoint = fbb.create_string(&a.ps_endpoint);
    let rack = fbb.create_string(&a.rack);
    fb::BrokerAdvertisementFb::create(
        fbb,
        &fb::BrokerAdvertisementFbArgs {
            host: Some(host),
            kafka_port: a.kafka_port,
            mqtt_port: a.mqtt_port,
            mesh_port: a.mesh_port,
            ps_endpoint: Some(ps_endpoint),
            sqs_enabled: a.sqs_enabled,
            rack: Some(rack),
        },
    )
}

pub(super) fn decode_advertisement(
    a: fb::BrokerAdvertisementFb<'_>,
) -> Result<BrokerAdvertisement> {
    Ok(BrokerAdvertisement {
        host: a
            .host()
            .ok_or_else(|| invalid("missing BrokerAdvertisementFb.host"))?
            .to_owned(),
        kafka_port: a.kafka_port(),
        mqtt_port: a.mqtt_port(),
        mesh_port: a.mesh_port(),
        ps_endpoint: a.ps_endpoint().unwrap_or_default().to_owned(),
        sqs_enabled: a.sqs_enabled(),
        rack: a.rack().unwrap_or_default().to_owned(),
    })
}

pub(super) fn encode_node_record<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &BrokerNodeRecord,
) -> WIPOffset<fb::BrokerNodeRecordFb<'a>> {
    let peer = encode_peer(fbb, r.peer);
    let boot_id = encode_uuid(fbb, &r.boot_id);
    let advertisement = encode_advertisement(fbb, &r.advertisement);
    let state = match r.state {
        BrokerNodeState::Alive => fb::BrokerNodeStateKind::Alive,
        BrokerNodeState::Dead => fb::BrokerNodeStateKind::Dead,
    };
    fb::BrokerNodeRecordFb::create(
        fbb,
        &fb::BrokerNodeRecordFbArgs {
            peer: Some(peer),
            boot_id: Some(boot_id),
            advertisement: Some(advertisement),
            state,
            last_renewal_ms: r.last_renewal_ms,
            renewal_seq: r.renewal_seq,
            last_kafka_join_epoch: r.last_kafka_join_epoch,
        },
    )
}

pub(super) fn decode_node_record(r: fb::BrokerNodeRecordFb<'_>) -> Result<BrokerNodeRecord> {
    let state = match r.state() {
        fb::BrokerNodeStateKind::Alive => BrokerNodeState::Alive,
        fb::BrokerNodeStateKind::Dead => BrokerNodeState::Dead,
        _ => return Err(invalid("unknown BrokerNodeStateKind")),
    };
    Ok(BrokerNodeRecord {
        peer: decode_peer(
            r.peer()
                .ok_or_else(|| invalid("missing BrokerNodeRecordFb.peer"))?,
        ),
        boot_id: decode_uuid(r.boot_id())?,
        advertisement: decode_advertisement(
            r.advertisement()
                .ok_or_else(|| invalid("missing BrokerNodeRecordFb.advertisement"))?,
        )?,
        state,
        last_renewal_ms: r.last_renewal_ms(),
        renewal_seq: r.renewal_seq(),
        last_kafka_join_epoch: r.last_kafka_join_epoch(),
    })
}

pub(super) fn encode_death_candidate<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: DeathCandidate,
) -> WIPOffset<fb::DeathCandidateFb<'a>> {
    fb::DeathCandidateFb::create(
        fbb,
        &fb::DeathCandidateFbArgs {
            broker_id: c.broker_id,
            incarnation_id: c.incarnation_id,
            died_at_ms: c.died_at_ms,
        },
    )
}

pub(super) fn decode_death_candidate(c: fb::DeathCandidateFb<'_>) -> DeathCandidate {
    DeathCandidate {
        broker_id: c.broker_id(),
        incarnation_id: c.incarnation_id(),
        died_at_ms: c.died_at_ms(),
    }
}

pub(super) fn encode_boot_status<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &BootStatus,
) -> WIPOffset<fb::BootStatusFb<'a>> {
    match s {
        BootStatus::Absent => fb::BootStatusFb::create(
            fbb,
            &fb::BootStatusFbArgs {
                kind: fb::BootStatusKind::Absent,
                record: None,
                peer: None,
                current_incarnation_id: 0,
            },
        ),
        BootStatus::Active(rec) => {
            let record = encode_node_record(fbb, rec);
            fb::BootStatusFb::create(
                fbb,
                &fb::BootStatusFbArgs {
                    kind: fb::BootStatusKind::Active,
                    record: Some(record),
                    peer: None,
                    current_incarnation_id: 0,
                },
            )
        }
        BootStatus::Replaced {
            peer,
            current_incarnation_id,
        } => {
            let p = encode_peer(fbb, *peer);
            fb::BootStatusFb::create(
                fbb,
                &fb::BootStatusFbArgs {
                    kind: fb::BootStatusKind::Replaced,
                    record: None,
                    peer: Some(p),
                    current_incarnation_id: *current_incarnation_id,
                },
            )
        }
    }
}

pub(super) fn decode_boot_status(s: fb::BootStatusFb<'_>) -> Result<BootStatus> {
    match s.kind() {
        fb::BootStatusKind::Absent => Ok(BootStatus::Absent),
        fb::BootStatusKind::Active => Ok(BootStatus::Active(decode_node_record(
            s.record()
                .ok_or_else(|| invalid("missing BootStatusFb.record"))?,
        )?)),
        fb::BootStatusKind::Replaced => Ok(BootStatus::Replaced {
            peer: decode_peer(
                s.peer()
                    .ok_or_else(|| invalid("missing BootStatusFb.peer"))?,
            ),
            current_incarnation_id: s.current_incarnation_id(),
        }),
        _ => Err(invalid("unknown BootStatusKind")),
    }
}

pub(super) fn encode_registration_status<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &RegistrationStatus,
) -> WIPOffset<fb::RegistrationStatusFb<'a>> {
    match s {
        RegistrationStatus::Live {
            last_renewal_ms,
            membership_epoch,
            kafka_epoch,
        } => fb::RegistrationStatusFb::create(
            fbb,
            &fb::RegistrationStatusFbArgs {
                kind: fb::RegistrationStatusKind::Live,
                last_renewal_ms: *last_renewal_ms,
                membership_epoch: *membership_epoch,
                kafka_epoch: *kafka_epoch,
                has_died_at_ms: false,
                died_at_ms: 0,
                current_incarnation_id: 0,
            },
        ),
        RegistrationStatus::Dead { died_at_ms } => fb::RegistrationStatusFb::create(
            fbb,
            &fb::RegistrationStatusFbArgs {
                kind: fb::RegistrationStatusKind::Dead,
                last_renewal_ms: 0,
                membership_epoch: 0,
                kafka_epoch: 0,
                has_died_at_ms: true,
                died_at_ms: *died_at_ms,
                current_incarnation_id: 0,
            },
        ),
        RegistrationStatus::Replaced {
            current_incarnation_id,
            died_at_ms,
        } => fb::RegistrationStatusFb::create(
            fbb,
            &fb::RegistrationStatusFbArgs {
                kind: fb::RegistrationStatusKind::Replaced,
                last_renewal_ms: 0,
                membership_epoch: 0,
                kafka_epoch: 0,
                has_died_at_ms: died_at_ms.is_some(),
                died_at_ms: died_at_ms.unwrap_or(0),
                current_incarnation_id: *current_incarnation_id,
            },
        ),
        RegistrationStatus::Absent => fb::RegistrationStatusFb::create(
            fbb,
            &fb::RegistrationStatusFbArgs {
                kind: fb::RegistrationStatusKind::Absent,
                ..Default::default()
            },
        ),
    }
}

pub(super) fn decode_registration_status(
    s: fb::RegistrationStatusFb<'_>,
) -> Result<RegistrationStatus> {
    match s.kind() {
        fb::RegistrationStatusKind::Live => Ok(RegistrationStatus::Live {
            last_renewal_ms: s.last_renewal_ms(),
            membership_epoch: s.membership_epoch(),
            kafka_epoch: s.kafka_epoch(),
        }),
        fb::RegistrationStatusKind::Dead => Ok(RegistrationStatus::Dead {
            died_at_ms: s.died_at_ms(),
        }),
        fb::RegistrationStatusKind::Replaced => Ok(RegistrationStatus::Replaced {
            current_incarnation_id: s.current_incarnation_id(),
            died_at_ms: s.has_died_at_ms().then(|| s.died_at_ms()),
        }),
        fb::RegistrationStatusKind::Absent => Ok(RegistrationStatus::Absent),
        _ => Err(invalid("unknown RegistrationStatusKind")),
    }
}

pub(super) fn encode_topic_state(s: TopicState) -> fb::TopicStateKind {
    match s {
        TopicState::Provisioning => fb::TopicStateKind::Provisioning,
        TopicState::Active => fb::TopicStateKind::Active,
        TopicState::Deleting => fb::TopicStateKind::Deleting,
        TopicState::Aborting => fb::TopicStateKind::Aborting,
        TopicState::Retired => fb::TopicStateKind::Retired,
    }
}

pub(super) fn decode_topic_state(s: fb::TopicStateKind) -> Result<TopicState> {
    match s {
        fb::TopicStateKind::Provisioning => Ok(TopicState::Provisioning),
        fb::TopicStateKind::Active => Ok(TopicState::Active),
        fb::TopicStateKind::Deleting => Ok(TopicState::Deleting),
        fb::TopicStateKind::Aborting => Ok(TopicState::Aborting),
        fb::TopicStateKind::Retired => Ok(TopicState::Retired),
        _ => Err(invalid("unknown TopicStateKind")),
    }
}

pub(super) fn encode_token<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    t: ProvisioningToken,
) -> WIPOffset<fb::ProvisioningTokenFb<'a>> {
    let ns = encode_uuid(fbb, &t.namespace_id);
    fb::ProvisioningTokenFb::create(
        fbb,
        &fb::ProvisioningTokenFbArgs {
            namespace_id: Some(ns),
            provision_seq: t.provision_seq,
        },
    )
}

pub(super) fn decode_token(t: fb::ProvisioningTokenFb<'_>) -> Result<ProvisioningToken> {
    Ok(ProvisioningToken {
        namespace_id: decode_uuid(t.namespace_id())?,
        provision_seq: t.provision_seq(),
    })
}

pub(super) fn encode_extent_policy<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    p: TopicExtentPolicy,
) -> WIPOffset<fb::TopicExtentPolicyFb<'a>> {
    fb::TopicExtentPolicyFb::create(
        fbb,
        &fb::TopicExtentPolicyFbArgs {
            min_capacity: p.min_capacity,
            max_capacity: p.max_capacity,
            cache: p.cache,
            scale_factor: p.scale_factor,
            enable_extent_pool: p.enable_extent_pool,
        },
    )
}

pub(super) fn decode_extent_policy(p: fb::TopicExtentPolicyFb<'_>) -> TopicExtentPolicy {
    TopicExtentPolicy {
        min_capacity: p.min_capacity(),
        max_capacity: p.max_capacity(),
        cache: p.cache(),
        scale_factor: p.scale_factor(),
        enable_extent_pool: p.enable_extent_pool(),
    }
}

pub(super) fn encode_string_vec<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    items: &[String],
) -> WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<&'a str>>> {
    let offsets: Vec<_> = items.iter().map(|s| fbb.create_string(s)).collect();
    fbb.create_vector(&offsets)
}

pub(super) fn decode_string_vec(
    v: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<&'_ str>>>,
) -> Vec<String> {
    v.map(|vec| vec.iter().map(str::to_owned).collect())
        .unwrap_or_default()
}

pub(super) fn encode_topic_spec<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    s: &TopicSpec,
) -> WIPOffset<fb::TopicSpecFb<'a>> {
    let name = fbb.create_string(&s.name);
    let extent_policy = encode_extent_policy(fbb, s.extent_policy);
    let default_filter = fbb.create_string(&s.default_filter);
    let initial_custom_filters = encode_string_vec(fbb, &s.initial_custom_filters);
    fb::TopicSpecFb::create(
        fbb,
        &fb::TopicSpecFbArgs {
            name: Some(name),
            num_partitions: s.num_partitions,
            replication_factor: s.replication_factor,
            storage_class: s.storage_class,
            timestamp_type: s.timestamp_type,
            retention_ms: s.retention_ms,
            max_message_bytes: s.max_message_bytes,
            mqtt_partition_strategy: s.mqtt_partition_strategy,
            extent_policy: Some(extent_policy),
            default_filter: Some(default_filter),
            initial_custom_filters: Some(initial_custom_filters),
            has_staged_bindings_gen: s.staged_bindings_gen.is_some(),
            staged_bindings_gen: s.staged_bindings_gen.unwrap_or(0),
        },
    )
}

pub(super) fn decode_topic_spec(s: fb::TopicSpecFb<'_>) -> Result<TopicSpec> {
    Ok(TopicSpec {
        name: s
            .name()
            .ok_or_else(|| invalid("missing TopicSpecFb.name"))?
            .to_owned(),
        num_partitions: s.num_partitions(),
        replication_factor: s.replication_factor(),
        storage_class: s.storage_class(),
        timestamp_type: s.timestamp_type(),
        retention_ms: s.retention_ms(),
        max_message_bytes: s.max_message_bytes(),
        mqtt_partition_strategy: s.mqtt_partition_strategy(),
        extent_policy: decode_extent_policy(
            s.extent_policy()
                .ok_or_else(|| invalid("missing TopicSpecFb.extent_policy"))?,
        ),
        default_filter: s
            .default_filter()
            .ok_or_else(|| invalid("missing TopicSpecFb.default_filter"))?
            .to_owned(),
        initial_custom_filters: decode_string_vec(s.initial_custom_filters()),
        staged_bindings_gen: s.has_staged_bindings_gen().then(|| s.staged_bindings_gen()),
    })
}

pub(super) fn encode_topic_partitions<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    parts: &[TopicPartitionRecord],
) -> WIPOffset<flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::TopicPartitionRecordFb<'a>>>>
{
    let offsets: Vec<_> = parts
        .iter()
        .map(|p| {
            fb::TopicPartitionRecordFb::create(
                fbb,
                &fb::TopicPartitionRecordFbArgs {
                    partition_idx: p.partition_idx,
                    stream_id: p.stream_id,
                },
            )
        })
        .collect();
    fbb.create_vector(&offsets)
}

pub(super) fn decode_topic_partitions(
    v: Option<
        flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::TopicPartitionRecordFb<'_>>>,
    >,
) -> Vec<TopicPartitionRecord> {
    v.map(|vec| {
        vec.iter()
            .map(|p| TopicPartitionRecord {
                partition_idx: p.partition_idx(),
                stream_id: p.stream_id(),
            })
            .collect()
    })
    .unwrap_or_default()
}

pub(super) fn encode_topic_descriptor<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    d: &TopicDescriptor,
) -> WIPOffset<fb::TopicDescriptorFb<'a>> {
    let topic_id = encode_uuid(fbb, &d.topic_id);
    let name = fbb.create_string(&d.name);
    let extent_policy = encode_extent_policy(fbb, d.extent_policy);
    let partitions = encode_topic_partitions(fbb, &d.partitions);
    fb::TopicDescriptorFb::create(
        fbb,
        &fb::TopicDescriptorFbArgs {
            topic_id: Some(topic_id),
            name: Some(name),
            num_partitions: d.num_partitions,
            replication_factor: d.replication_factor,
            storage_class: d.storage_class,
            timestamp_type: d.timestamp_type,
            retention_ms: d.retention_ms,
            max_message_bytes: d.max_message_bytes,
            mqtt_partition_strategy: d.mqtt_partition_strategy,
            extent_policy: Some(extent_policy),
            state: encode_topic_state(d.state),
            active_bindings_gen: d.active_bindings_gen,
            bindings_version: d.bindings_version,
            topic_version: d.topic_version,
            partitions: Some(partitions),
        },
    )
}

pub(super) fn decode_topic_descriptor(d: fb::TopicDescriptorFb<'_>) -> Result<TopicDescriptor> {
    Ok(TopicDescriptor {
        topic_id: decode_uuid(d.topic_id())?,
        name: d
            .name()
            .ok_or_else(|| invalid("missing TopicDescriptorFb.name"))?
            .to_owned(),
        num_partitions: d.num_partitions(),
        replication_factor: d.replication_factor(),
        storage_class: d.storage_class(),
        timestamp_type: d.timestamp_type(),
        retention_ms: d.retention_ms(),
        max_message_bytes: d.max_message_bytes(),
        mqtt_partition_strategy: d.mqtt_partition_strategy(),
        extent_policy: decode_extent_policy(
            d.extent_policy()
                .ok_or_else(|| invalid("missing TopicDescriptorFb.extent_policy"))?,
        ),
        state: decode_topic_state(d.state())?,
        active_bindings_gen: d.active_bindings_gen(),
        bindings_version: d.bindings_version(),
        topic_version: d.topic_version(),
        partitions: decode_topic_partitions(d.partitions()),
    })
}

pub(super) fn encode_topic_work<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    w: &TopicWorkRecord,
) -> WIPOffset<fb::TopicWorkRecordFb<'a>> {
    let topic_id = encode_uuid(fbb, &w.topic_id);
    let op_id = encode_uuid(fbb, &w.op_id);
    let token = encode_token(fbb, w.token);
    let spec = encode_topic_spec(fbb, &w.spec);
    let recorded_partitions = encode_topic_partitions(fbb, &w.recorded_partitions);
    let removed_partitions = fbb.create_vector(&w.removed_partitions);
    fb::TopicWorkRecordFb::create(
        fbb,
        &fb::TopicWorkRecordFbArgs {
            topic_id: Some(topic_id),
            op_id: Some(op_id),
            token: Some(token),
            state: encode_topic_state(w.state),
            sm_creates_closed: w.sm_creates_closed,
            spec: Some(spec),
            recorded_partitions: Some(recorded_partitions),
            removed_partitions: Some(removed_partitions),
            topic_version: w.topic_version,
        },
    )
}

pub(super) fn decode_topic_work(w: fb::TopicWorkRecordFb<'_>) -> Result<TopicWorkRecord> {
    Ok(TopicWorkRecord {
        topic_id: decode_uuid(w.topic_id())?,
        op_id: decode_uuid(w.op_id())?,
        token: decode_token(
            w.token()
                .ok_or_else(|| invalid("missing TopicWorkRecordFb.token"))?,
        )?,
        state: decode_topic_state(w.state())?,
        sm_creates_closed: w.sm_creates_closed(),
        spec: decode_topic_spec(
            w.spec()
                .ok_or_else(|| invalid("missing TopicWorkRecordFb.spec"))?,
        )?,
        recorded_partitions: decode_topic_partitions(w.recorded_partitions()),
        removed_partitions: w
            .removed_partitions()
            .map(|v| v.iter().collect())
            .unwrap_or_default(),
        topic_version: w.topic_version(),
    })
}

pub(super) fn encode_binding_record<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    b: &BindingRecord,
) -> WIPOffset<fb::BindingRecordFb<'a>> {
    let destination_type = match b.destination_type {
        BindingDestinationType::Stream => fb::BindingDestTypeKind::Stream,
        BindingDestinationType::Queue => fb::BindingDestTypeKind::Queue,
        BindingDestinationType::Subscription => fb::BindingDestTypeKind::Subscription,
    };
    let destination_id = encode_uuid(fbb, &b.destination_id);
    let topic_filter = fbb.create_string(&b.topic_filter);
    fb::BindingRecordFb::create(
        fbb,
        &fb::BindingRecordFbArgs {
            binding_id: b.binding_id,
            destination_type,
            destination_id: Some(destination_id),
            bindings_gen: b.bindings_gen,
            topic_filter: Some(topic_filter),
            is_default: b.is_default,
        },
    )
}

pub(super) fn decode_binding_record(b: fb::BindingRecordFb<'_>) -> Result<BindingRecord> {
    let destination_type = match b.destination_type() {
        fb::BindingDestTypeKind::Stream => BindingDestinationType::Stream,
        fb::BindingDestTypeKind::Queue => BindingDestinationType::Queue,
        fb::BindingDestTypeKind::Subscription => BindingDestinationType::Subscription,
        _ => return Err(invalid("unknown BindingDestTypeKind")),
    };
    Ok(BindingRecord {
        binding_id: b.binding_id(),
        destination_type,
        destination_id: decode_uuid(b.destination_id())?,
        bindings_gen: b.bindings_gen(),
        topic_filter: b
            .topic_filter()
            .ok_or_else(|| invalid("missing BindingRecordFb.topic_filter"))?
            .to_owned(),
        is_default: b.is_default(),
    })
}

pub(super) fn encode_binding_change<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: &BindingChange,
) -> WIPOffset<fb::BindingChangeFb<'a>> {
    match c {
        BindingChange::Set(v) => {
            let filters = encode_string_vec(fbb, v);
            fb::BindingChangeFb::create(
                fbb,
                &fb::BindingChangeFbArgs {
                    kind: fb::BindingChangeKind::Set,
                    filters: Some(filters),
                    bindings_gen: 0,
                },
            )
        }
        BindingChange::Add(v) => {
            let filters = encode_string_vec(fbb, v);
            fb::BindingChangeFb::create(
                fbb,
                &fb::BindingChangeFbArgs {
                    kind: fb::BindingChangeKind::Add,
                    filters: Some(filters),
                    bindings_gen: 0,
                },
            )
        }
        BindingChange::Subtract(v) => {
            let filters = encode_string_vec(fbb, v);
            fb::BindingChangeFb::create(
                fbb,
                &fb::BindingChangeFbArgs {
                    kind: fb::BindingChangeKind::Subtract,
                    filters: Some(filters),
                    bindings_gen: 0,
                },
            )
        }
        BindingChange::Clear => fb::BindingChangeFb::create(
            fbb,
            &fb::BindingChangeFbArgs {
                kind: fb::BindingChangeKind::Clear,
                filters: None,
                bindings_gen: 0,
            },
        ),
        BindingChange::CommitStaged { bindings_gen } => fb::BindingChangeFb::create(
            fbb,
            &fb::BindingChangeFbArgs {
                kind: fb::BindingChangeKind::CommitStaged,
                filters: None,
                bindings_gen: *bindings_gen,
            },
        ),
    }
}

pub(super) fn decode_binding_change(c: fb::BindingChangeFb<'_>) -> Result<BindingChange> {
    match c.kind() {
        fb::BindingChangeKind::Set => Ok(BindingChange::Set(decode_string_vec(c.filters()))),
        fb::BindingChangeKind::Add => Ok(BindingChange::Add(decode_string_vec(c.filters()))),
        fb::BindingChangeKind::Subtract => {
            Ok(BindingChange::Subtract(decode_string_vec(c.filters())))
        }
        fb::BindingChangeKind::Clear => Ok(BindingChange::Clear),
        fb::BindingChangeKind::CommitStaged => Ok(BindingChange::CommitStaged {
            bindings_gen: c.bindings_gen(),
        }),
        _ => Err(invalid("unknown BindingChangeKind")),
    }
}

pub(super) fn encode_topic_lookup_key<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    k: &TopicLookupKey,
) -> WIPOffset<fb::TopicLookupKeyFb<'a>> {
    match k {
        TopicLookupKey::Name(name) => {
            let n = fbb.create_string(name);
            fb::TopicLookupKeyFb::create(
                fbb,
                &fb::TopicLookupKeyFbArgs {
                    by_id: false,
                    name: Some(n),
                    topic_id: None,
                },
            )
        }
        TopicLookupKey::Id(id) => {
            let tid = encode_uuid(fbb, id);
            fb::TopicLookupKeyFb::create(
                fbb,
                &fb::TopicLookupKeyFbArgs {
                    by_id: true,
                    name: None,
                    topic_id: Some(tid),
                },
            )
        }
    }
}

pub(super) fn decode_topic_lookup_key(k: fb::TopicLookupKeyFb<'_>) -> Result<TopicLookupKey> {
    if k.by_id() {
        Ok(TopicLookupKey::Id(decode_uuid(k.topic_id())?))
    } else {
        Ok(TopicLookupKey::Name(
            k.name()
                .ok_or_else(|| invalid("missing TopicLookupKeyFb.name"))?
                .to_owned(),
        ))
    }
}

pub(super) fn encode_atg_ns(ns: AtgNamespaceRoot) -> fb::AtgNamespaceKind {
    match ns {
        AtgNamespaceRoot::Standard => fb::AtgNamespaceKind::Standard,
        AtgNamespaceRoot::SystemDollar => fb::AtgNamespaceKind::SystemDollar,
    }
}

pub(super) fn decode_atg_ns(ns: fb::AtgNamespaceKind) -> Result<AtgNamespaceRoot> {
    match ns {
        fb::AtgNamespaceKind::Standard => Ok(AtgNamespaceRoot::Standard),
        fb::AtgNamespaceKind::SystemDollar => Ok(AtgNamespaceRoot::SystemDollar),
        _ => Err(invalid("unknown AtgNamespaceKind")),
    }
}

pub(super) fn encode_atg_spec<'a>(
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

pub(super) fn decode_atg_spec(s: fb::AtgStreamSpecFb<'_>) -> Result<AtgStreamSpec> {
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

pub(super) fn encode_atg_state(s: AtgStreamState) -> fb::AtgStreamStateKind {
    match s {
        AtgStreamState::Provisioning => fb::AtgStreamStateKind::Provisioning,
        AtgStreamState::Ready => fb::AtgStreamStateKind::Ready,
    }
}

pub(super) fn decode_atg_state(s: fb::AtgStreamStateKind) -> Result<AtgStreamState> {
    match s {
        fb::AtgStreamStateKind::Provisioning => Ok(AtgStreamState::Provisioning),
        fb::AtgStreamStateKind::Ready => Ok(AtgStreamState::Ready),
        _ => Err(invalid("unknown AtgStreamStateKind")),
    }
}

pub(super) fn encode_atg_branch_entry<'a>(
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

pub(super) fn decode_atg_branch_entry(e: fb::AtgBranchEntryFb<'_>) -> Result<AtgBranchEntry> {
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

pub(super) fn encode_pending_atg_stream<'a>(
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

pub(super) fn decode_pending_atg_stream(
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

pub(super) fn encode_group_state(s: GroupStateKind) -> fb::GroupStateKindFb {
    match s {
        GroupStateKind::Empty => fb::GroupStateKindFb::Empty,
        GroupStateKind::PreparingRebalance => fb::GroupStateKindFb::PreparingRebalance,
        GroupStateKind::CompletingRebalance => fb::GroupStateKindFb::CompletingRebalance,
        GroupStateKind::Stable => fb::GroupStateKindFb::Stable,
        GroupStateKind::Dead => fb::GroupStateKindFb::Dead,
    }
}

pub(super) fn decode_group_state(s: fb::GroupStateKindFb) -> Result<GroupStateKind> {
    match s {
        fb::GroupStateKindFb::Empty => Ok(GroupStateKind::Empty),
        fb::GroupStateKindFb::PreparingRebalance => Ok(GroupStateKind::PreparingRebalance),
        fb::GroupStateKindFb::CompletingRebalance => Ok(GroupStateKind::CompletingRebalance),
        fb::GroupStateKindFb::Stable => Ok(GroupStateKind::Stable),
        fb::GroupStateKindFb::Dead => Ok(GroupStateKind::Dead),
        _ => Err(invalid("unknown GroupStateKindFb")),
    }
}

pub(super) fn encode_coord_token<'a>(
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

pub(super) fn decode_coord_token(t: fb::CoordinatorTokenFb<'_>) -> Result<CoordinatorToken> {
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

pub(super) fn encode_group_header<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    h: &GroupHeader,
) -> WIPOffset<fb::GroupHeaderFb<'a>> {
    let group_id = fbb.create_string(&h.group_id);
    let protocol_type = fbb.create_string(&h.protocol_type);
    let protocol_name = fbb.create_string(&h.protocol_name);
    let leader_id = fbb.create_string(&h.leader_id);
    fb::GroupHeaderFb::create(
        fbb,
        &fb::GroupHeaderFbArgs {
            group_id: Some(group_id),
            state: encode_group_state(h.state),
            generation_id: h.generation_id,
            protocol_type: Some(protocol_type),
            protocol_name: Some(protocol_name),
            leader_id: Some(leader_id),
        },
    )
}

pub(super) fn decode_group_header(h: fb::GroupHeaderFb<'_>) -> Result<GroupHeader> {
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
    })
}

pub(super) fn encode_group_member<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    m: &GroupMemberRecord,
) -> WIPOffset<fb::GroupMemberRecordFb<'a>> {
    let member_id = fbb.create_string(&m.member_id);
    let group_instance_id = m.group_instance_id.as_deref().map(|s| fbb.create_string(s));
    let client_id = fbb.create_string(&m.client_id);
    let client_host = fbb.create_string(&m.client_host);
    let subscription_meta = m
        .subscription_meta
        .as_ref()
        .map(|b| fbb.create_vector(b.as_ref()));
    let assignment = m.assignment.as_ref().map(|b| fbb.create_vector(b.as_ref()));
    fb::GroupMemberRecordFb::create(
        fbb,
        &fb::GroupMemberRecordFbArgs {
            member_id: Some(member_id),
            group_instance_id,
            client_id: Some(client_id),
            client_host: Some(client_host),
            session_timeout_ms: m.session_timeout_ms,
            rebalance_timeout_ms: m.rebalance_timeout_ms,
            has_subscription_meta: m.subscription_meta.is_some(),
            subscription_meta,
            has_assignment: m.assignment.is_some(),
            assignment,
        },
    )
}

pub(super) fn decode_group_member(m: fb::GroupMemberRecordFb<'_>) -> Result<GroupMemberRecord> {
    Ok(GroupMemberRecord {
        member_id: m
            .member_id()
            .ok_or_else(|| invalid("missing GroupMemberRecordFb.member_id"))?
            .to_owned(),
        group_instance_id: m.group_instance_id().map(str::to_owned),
        client_id: m.client_id().unwrap_or_default().to_owned(),
        client_host: m.client_host().unwrap_or_default().to_owned(),
        session_timeout_ms: m.session_timeout_ms(),
        rebalance_timeout_ms: m.rebalance_timeout_ms(),
        subscription_meta: m
            .has_subscription_meta()
            .then(|| Bytes::copy_from_slice(m.subscription_meta().map_or(&[][..], |v| v.bytes()))),
        assignment: m
            .has_assignment()
            .then(|| Bytes::copy_from_slice(m.assignment().map_or(&[][..], |v| v.bytes()))),
    })
}

pub(super) fn encode_listed_group<'a>(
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

pub(super) fn decode_listed_group(g: fb::ListedGroupEntryFb<'_>) -> Result<ListedGroupEntry> {
    Ok(ListedGroupEntry {
        group_id: g
            .group_id()
            .ok_or_else(|| invalid("missing ListedGroupEntryFb.group_id"))?
            .to_owned(),
        state: decode_group_state(g.state())?,
        protocol_type: g.protocol_type().unwrap_or_default().to_owned(),
    })
}

pub(super) fn encode_offset_commit_item<'a>(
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

pub(super) fn decode_offset_commit_item(e: fb::OffsetCommitItemFb<'_>) -> Result<OffsetCommitItem> {
    Ok(OffsetCommitItem {
        topic_id: decode_uuid(e.topic_id())?,
        partition: e.partition(),
        offset: e.offset(),
        leader_epoch: e.leader_epoch(),
        metadata: e.metadata().unwrap_or_default().to_owned(),
    })
}

pub(super) fn encode_offset_item_status(s: OffsetItemStatus) -> fb::OffsetItemStatusKind {
    match s {
        OffsetItemStatus::Ok => fb::OffsetItemStatusKind::Ok,
        OffsetItemStatus::UnknownTopicOrPartition => {
            fb::OffsetItemStatusKind::UnknownTopicOrPartition
        }
    }
}

pub(super) fn decode_offset_item_status(s: fb::OffsetItemStatusKind) -> Result<OffsetItemStatus> {
    match s {
        fb::OffsetItemStatusKind::Ok => Ok(OffsetItemStatus::Ok),
        fb::OffsetItemStatusKind::UnknownTopicOrPartition => {
            Ok(OffsetItemStatus::UnknownTopicOrPartition)
        }
        _ => Err(invalid("unknown OffsetItemStatusKind")),
    }
}

pub(super) fn encode_offset_fetch_req_topic<'a>(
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

pub(super) fn decode_offset_fetch_req_topic(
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

pub(super) fn encode_fetched_offset<'a>(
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

pub(super) fn decode_fetched_offset(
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

pub(super) fn encode_ordinary_route_change<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: &OrdinaryRouteChange,
) -> WIPOffset<fb::OrdinaryRouteChangeFb<'a>> {
    let filter = fbb.create_string(&c.filter);
    fb::OrdinaryRouteChangeFb::create(
        fbb,
        &fb::OrdinaryRouteChangeFbArgs {
            filter: Some(filter),
            present: c.present,
        },
    )
}

pub(super) fn decode_ordinary_route_change(
    c: fb::OrdinaryRouteChangeFb<'_>,
) -> Result<OrdinaryRouteChange> {
    Ok(OrdinaryRouteChange {
        filter: c
            .filter()
            .ok_or_else(|| invalid("missing OrdinaryRouteChangeFb.filter"))?
            .to_owned(),
        present: c.present(),
    })
}

pub(super) fn encode_shared_route_change<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    c: &SharedRouteChange,
) -> WIPOffset<fb::SharedRouteChangeFb<'a>> {
    let share_group = fbb.create_string(&c.share_group);
    let filter = fbb.create_string(&c.filter);
    fb::SharedRouteChangeFb::create(
        fbb,
        &fb::SharedRouteChangeFbArgs {
            share_group: Some(share_group),
            filter: Some(filter),
            local_members: c.local_members,
        },
    )
}

pub(super) fn decode_shared_route_change(
    c: fb::SharedRouteChangeFb<'_>,
) -> Result<SharedRouteChange> {
    Ok(SharedRouteChange {
        share_group: c
            .share_group()
            .ok_or_else(|| invalid("missing SharedRouteChangeFb.share_group"))?
            .to_owned(),
        filter: c
            .filter()
            .ok_or_else(|| invalid("missing SharedRouteChangeFb.filter"))?
            .to_owned(),
        local_members: c.local_members(),
    })
}

pub(super) fn encode_shared_route_entry<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    e: &SharedRouteEntry,
) -> WIPOffset<fb::SharedRouteEntryFb<'a>> {
    let share_group = fbb.create_string(&e.share_group);
    let filter = fbb.create_string(&e.filter);
    fb::SharedRouteEntryFb::create(
        fbb,
        &fb::SharedRouteEntryFbArgs {
            share_group: Some(share_group),
            filter: Some(filter),
            local_members: e.local_members,
        },
    )
}

pub(super) fn decode_shared_route_entry(e: fb::SharedRouteEntryFb<'_>) -> Result<SharedRouteEntry> {
    Ok(SharedRouteEntry {
        share_group: e
            .share_group()
            .ok_or_else(|| invalid("missing SharedRouteEntryFb.share_group"))?
            .to_owned(),
        filter: e
            .filter()
            .ok_or_else(|| invalid("missing SharedRouteEntryFb.filter"))?
            .to_owned(),
        local_members: e.local_members(),
    })
}

fn encode_staging_kind(k: StagingKind) -> fb::StagingKindFb {
    match k {
        StagingKind::GroupSnapshot => fb::StagingKindFb::GroupSnapshot,
        StagingKind::TopicBindings => fb::StagingKindFb::TopicBindings,
    }
}

fn decode_staging_kind(k: fb::StagingKindFb) -> Result<StagingKind> {
    match k {
        fb::StagingKindFb::GroupSnapshot => Ok(StagingKind::GroupSnapshot),
        fb::StagingKindFb::TopicBindings => Ok(StagingKind::TopicBindings),
        _ => Err(invalid("unknown StagingKindFb")),
    }
}

fn decode_sha256(v: Option<flatbuffers::Vector<'_, u8>>) -> Result<[u8; 32]> {
    let bytes = v.ok_or_else(|| invalid("missing sha256"))?.bytes();
    bytes
        .try_into()
        .map_err(|_| invalid("sha256 must be 32 bytes"))
}

pub(super) fn encode_begin_version<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &BeginVersionRequest,
) -> WIPOffset<fb::BeginVersionReqFb<'a>> {
    let owner_key = fbb.create_vector(&r.owner_key);
    let coordinator_token = r
        .coordinator_token
        .as_ref()
        .map(|t| encode_coord_token(fbb, t));
    fb::BeginVersionReqFb::create(
        fbb,
        &fb::BeginVersionReqFbArgs {
            owner_key: Some(owner_key),
            kind: encode_staging_kind(r.kind),
            base_version: r.base_version,
            expected_records: r.expected_records,
            expected_bytes: r.expected_bytes,
            coordinator_token,
        },
    )
}

pub(super) fn decode_begin_version(r: fb::BeginVersionReqFb<'_>) -> Result<BeginVersionRequest> {
    Ok(BeginVersionRequest {
        owner_key: Bytes::copy_from_slice(r.owner_key().map_or(&[][..], |v| v.bytes())),
        kind: decode_staging_kind(r.kind())?,
        base_version: r.base_version(),
        expected_records: r.expected_records(),
        expected_bytes: r.expected_bytes(),
        coordinator_token: r.coordinator_token().map(decode_coord_token).transpose()?,
    })
}

pub(super) fn encode_put_part<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &PutPartRequest,
) -> WIPOffset<fb::PutPartReqFb<'a>> {
    let owner_key = fbb.create_vector(&r.owner_key);
    let payload = fbb.create_vector(&r.payload);
    let payload_sha256 = fbb.create_vector(&r.payload_sha256);
    fb::PutPartReqFb::create(
        fbb,
        &fb::PutPartReqFbArgs {
            owner_key: Some(owner_key),
            kind: encode_staging_kind(r.kind),
            staged_version: r.staged_version,
            ordinal: r.ordinal,
            records_in_part: r.records_in_part,
            payload: Some(payload),
            payload_sha256: Some(payload_sha256),
        },
    )
}

pub(super) fn decode_put_part(r: fb::PutPartReqFb<'_>) -> Result<PutPartRequest> {
    Ok(PutPartRequest {
        owner_key: Bytes::copy_from_slice(r.owner_key().map_or(&[][..], |v| v.bytes())),
        kind: decode_staging_kind(r.kind())?,
        staged_version: r.staged_version(),
        ordinal: r.ordinal(),
        records_in_part: r.records_in_part(),
        payload: Bytes::copy_from_slice(r.payload().map_or(&[][..], |v| v.bytes())),
        payload_sha256: decode_sha256(r.payload_sha256())?,
    })
}

pub(super) fn encode_commit_version<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &CommitVersionRequest,
) -> WIPOffset<fb::CommitVersionReqFb<'a>> {
    let owner_key = fbb.create_vector(&r.owner_key);
    let total_sha256 = fbb.create_vector(&r.total_sha256);
    let coordinator_token = r
        .coordinator_token
        .as_ref()
        .map(|t| encode_coord_token(fbb, t));
    let group_header = r.group_header.as_ref().map(|h| encode_group_header(fbb, h));
    fb::CommitVersionReqFb::create(
        fbb,
        &fb::CommitVersionReqFbArgs {
            owner_key: Some(owner_key),
            kind: encode_staging_kind(r.kind),
            staged_version: r.staged_version,
            base_version: r.base_version,
            total_sha256: Some(total_sha256),
            coordinator_token,
            has_state_version: r.state_version.is_some(),
            state_version: r.state_version.unwrap_or(0),
            group_header,
        },
    )
}

pub(super) fn decode_commit_version(r: fb::CommitVersionReqFb<'_>) -> Result<CommitVersionRequest> {
    Ok(CommitVersionRequest {
        owner_key: Bytes::copy_from_slice(r.owner_key().map_or(&[][..], |v| v.bytes())),
        kind: decode_staging_kind(r.kind())?,
        staged_version: r.staged_version(),
        base_version: r.base_version(),
        total_sha256: decode_sha256(r.total_sha256())?,
        coordinator_token: r.coordinator_token().map(decode_coord_token).transpose()?,
        state_version: r.has_state_version().then(|| r.state_version()),
        group_header: r.group_header().map(decode_group_header).transpose()?,
    })
}

pub(super) fn encode_abort_version<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &AbortVersionRequest,
) -> WIPOffset<fb::AbortVersionReqFb<'a>> {
    let owner_key = fbb.create_vector(&r.owner_key);
    fb::AbortVersionReqFb::create(
        fbb,
        &fb::AbortVersionReqFbArgs {
            owner_key: Some(owner_key),
            kind: encode_staging_kind(r.kind),
            staged_version: r.staged_version,
        },
    )
}

pub(super) fn decode_abort_version(r: fb::AbortVersionReqFb<'_>) -> Result<AbortVersionRequest> {
    Ok(AbortVersionRequest {
        owner_key: Bytes::copy_from_slice(r.owner_key().map_or(&[][..], |v| v.bytes())),
        kind: decode_staging_kind(r.kind())?,
        staged_version: r.staged_version(),
    })
}

pub(super) fn encode_read_blob_chunk<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    r: &ReadBlobChunkRequest,
) -> WIPOffset<fb::ReadBlobChunkReqFb<'a>> {
    let owner_key = fbb.create_vector(&r.owner_key);
    let record_key = fbb.create_vector(&r.record_key);
    fb::ReadBlobChunkReqFb::create(
        fbb,
        &fb::ReadBlobChunkReqFbArgs {
            owner_key: Some(owner_key),
            kind: encode_staging_kind(r.kind),
            version: r.version,
            record_key: Some(record_key),
            field_tag: r.field_tag,
            chunk_ordinal: r.chunk_ordinal,
        },
    )
}

pub(super) fn decode_read_blob_chunk(
    r: fb::ReadBlobChunkReqFb<'_>,
) -> Result<ReadBlobChunkRequest> {
    Ok(ReadBlobChunkRequest {
        owner_key: Bytes::copy_from_slice(r.owner_key().map_or(&[][..], |v| v.bytes())),
        kind: decode_staging_kind(r.kind())?,
        version: r.version(),
        record_key: Bytes::copy_from_slice(r.record_key().map_or(&[][..], |v| v.bytes())),
        field_tag: r.field_tag(),
        chunk_ordinal: r.chunk_ordinal(),
    })
}

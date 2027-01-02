//! FlatBuffers primitive and domain DTO encoders/decoders for PM broker metadata.

mod domain;

pub(super) use self::domain::*;

use bytes::Bytes;
use flatbuffers::{FlatBufferBuilder, WIPOffset};

use crate::broker::{
    BindingChange, BindingDestinationType, BindingRecord, BootStatus, BrokerAdvertisement,
    BrokerCaller, BrokerCursor, BrokerNodeRecord, BrokerNodeState, BrokerPolicy, DeathCandidate,
    Peer, ProvisioningToken, RegistrationStatus, TopicDescriptor, TopicExtentPolicy,
    TopicLookupKey, TopicPartitionRecord, TopicSpec, TopicState, TopicWorkRecord,
};
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_uuid, encode_uuid};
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
            mqtt_routes_table_id: p.mqtt_routes_table_id,
            mqtt_routes_buckets: p.mqtt_routes_buckets,
            kafka_group_payloads_table_id: p.kafka_group_payloads_table_id,
            kafka_group_payloads_buckets: p.kafka_group_payloads_buckets,
            offload_dev_rf: p.offload_dev_rf,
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
        mqtt_routes_table_id: p.mqtt_routes_table_id(),
        mqtt_routes_buckets: p.mqtt_routes_buckets(),
        kafka_group_payloads_table_id: p.kafka_group_payloads_table_id(),
        kafka_group_payloads_buckets: p.kafka_group_payloads_buckets(),
        offload_dev_rf: p.offload_dev_rf(),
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

//! RocksDB executor for PM broker topic lifecycle, partition manifests, and split-generation bindings.

use std::io;

use partition_api::broker::{
    BeginTopicResult, BindingChange, BindingDestinationType, BindingRecord, BindingsPage,
    BrokerCursor, BrokerError, BrokerMutation, BrokerQuery, BrokerResult, ChangeBindingsResult,
    MAX_BROKER_PAGE_ROWS, PendingTopicsPage, ProvisioningToken, PublishTopicResult,
    PurgeTopicPageResult, RecordPartitionResult, TopicDescriptor, TopicLookupKey,
    TopicLookupResult, TopicPartitionRecord, TopicSpec, TopicState, TopicWorkRecord, TopicsPage,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BatchOps, db_get, snap_get};
use crate::broker::keys::{
    PREFIX_BINDING, PREFIX_TOPIC, binding_dest_prefix, binding_gen_prefix, binding_key, topic_key,
    topic_name_key, topic_part_key, topic_part_prefix, topic_removed_key, topic_removed_prefix,
    topic_stream_key,
};
use crate::broker::{BrokerCounters, BrokerPolicyRecord};

const CURSOR_SCOPE_TOPICS: u8 = 10;
const CURSOR_SCOPE_PENDING_TOPICS: u8 = 11;
const CURSOR_SCOPE_BINDINGS: u8 = 12;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct TopicStateRecord {
    pub topic_id: Uuid,
    pub op_id: Uuid,
    pub token: ProvisioningToken,
    pub state: TopicState,
    pub sm_creates_closed: bool,
    pub spec: TopicSpec,
    pub mqtt_partition_strategy: u8,
    pub recorded_partitions: u32,
    pub active_bindings_gen: u64,
    pub bindings_version: u64,
    pub topic_version: u64,
    pub retired_at_ms: Option<u64>,
}

fn load_partitions_snap(
    snap: &SnapshotWithThreadMode<'_, DB>,
    topic_id: Uuid,
) -> io::Result<Vec<TopicPartitionRecord>> {
    let prefix = topic_part_prefix(topic_id);
    let mut parts = Vec::new();
    for item in snap.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(&prefix) {
            break;
        }
        let Some(rest) = k.strip_prefix(prefix.as_slice()) else {
            continue;
        };
        if rest.len() != 4 {
            continue;
        }
        let idx = partition_api::broker::algo::decode_i32_ordered(rest.try_into().unwrap());
        let stream_id: u32 = serde_json::from_slice(&v).map_err(io::Error::other)?;
        parts.push(TopicPartitionRecord {
            partition_idx: idx,
            stream_id,
        });
    }
    Ok(parts)
}

fn load_removed_snap(
    snap: &SnapshotWithThreadMode<'_, DB>,
    topic_id: Uuid,
) -> io::Result<Vec<i32>> {
    let prefix = topic_removed_prefix(topic_id);
    let mut removed = Vec::new();
    for item in snap.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
        let (k, _) = item.map_err(io::Error::other)?;
        if !k.starts_with(&prefix) {
            break;
        }
        let Some(rest) = k.strip_prefix(prefix.as_slice()) else {
            continue;
        };
        if rest.len() == 4 {
            removed.push(partition_api::broker::algo::decode_i32_ordered(
                rest.try_into().unwrap(),
            ));
        }
    }
    Ok(removed)
}

fn to_descriptor(rec: &TopicStateRecord, partitions: Vec<TopicPartitionRecord>) -> TopicDescriptor {
    TopicDescriptor {
        topic_id: rec.topic_id,
        name: rec.spec.name.clone(),
        num_partitions: rec.spec.num_partitions,
        replication_factor: rec.spec.replication_factor,
        storage_class: rec.spec.storage_class,
        timestamp_type: rec.spec.timestamp_type,
        retention_ms: rec.spec.retention_ms,
        max_message_bytes: rec.spec.max_message_bytes,
        mqtt_partition_strategy: rec.mqtt_partition_strategy,
        extent_policy: rec.spec.extent_policy,
        state: rec.state,
        active_bindings_gen: rec.active_bindings_gen,
        bindings_version: rec.bindings_version,
        topic_version: rec.topic_version,
        partitions,
    }
}

fn to_work(
    rec: &TopicStateRecord,
    recorded_partitions: Vec<TopicPartitionRecord>,
    removed_partitions: Vec<i32>,
) -> TopicWorkRecord {
    TopicWorkRecord {
        topic_id: rec.topic_id,
        op_id: rec.op_id,
        token: rec.token,
        state: rec.state,
        sm_creates_closed: rec.sm_creates_closed,
        spec: rec.spec.clone(),
        recorded_partitions,
        removed_partitions,
        topic_version: rec.topic_version,
    }
}

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::GetTopic { key } => {
            let tid = match key {
                TopicLookupKey::Id(id) => Some(*id),
                TopicLookupKey::Name(name) => snap_get::<Uuid>(snap, &topic_name_key(name))?,
            };
            let topic = match tid {
                Some(id) => match snap_get::<TopicStateRecord>(snap, &topic_key(id))? {
                    Some(rec) if rec.state == TopicState::Active => {
                        let parts = load_partitions_snap(snap, id)?;
                        Some(to_descriptor(&rec, parts))
                    }
                    _ => None,
                },
                None => None,
            };
            Ok(Ok(BrokerResult::TopicLookup(TopicLookupResult {
                topic_visibility_revision: counters.topic_visibility_revision,
                topic,
            })))
        }
        BrokerQuery::ListTopics { cursor } => {
            let start = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_TOPICS
                        || c.read_version != counters.topic_visibility_revision
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    next_after(&c.exclusive_last_key)
                }
                None => PREFIX_TOPIC.to_vec(),
            };
            let mut topics = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_TOPIC) {
                    break;
                }
                let rec: TopicStateRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
                if rec.state != TopicState::Active {
                    continue;
                }
                if topics.len() >= MAX_BROKER_PAGE_ROWS {
                    has_more = true;
                    break;
                }
                let parts = load_partitions_snap(snap, rec.topic_id)?;
                last_key = k.to_vec();
                topics.push(to_descriptor(&rec, parts));
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_TOPICS,
                read_version: counters.topic_visibility_revision,
                exclusive_last_key: last_key.into(),
            });
            Ok(Ok(BrokerResult::Topics(TopicsPage {
                topic_visibility_revision: counters.topic_visibility_revision,
                topics,
                next,
            })))
        }
        BrokerQuery::GetTopicWork { topic_id } => {
            let work = match snap_get::<TopicStateRecord>(snap, &topic_key(*topic_id))? {
                Some(rec) => {
                    let parts = load_partitions_snap(snap, *topic_id)?;
                    let removed = load_removed_snap(snap, *topic_id)?;
                    Some(to_work(&rec, parts, removed))
                }
                None => None,
            };
            Ok(Ok(BrokerResult::TopicWork(work)))
        }
        BrokerQuery::ListPendingTopics { cursor } => {
            let start = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_PENDING_TOPICS {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    next_after(&c.exclusive_last_key)
                }
                None => PREFIX_TOPIC.to_vec(),
            };
            let mut topics = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_TOPIC) {
                    break;
                }
                let rec: TopicStateRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
                if matches!(rec.state, TopicState::Active | TopicState::Retired) {
                    continue;
                }
                if topics.len() >= MAX_BROKER_PAGE_ROWS {
                    has_more = true;
                    break;
                }
                let parts = load_partitions_snap(snap, rec.topic_id)?;
                let removed = load_removed_snap(snap, rec.topic_id)?;
                last_key = k.to_vec();
                topics.push(to_work(&rec, parts, removed));
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_PENDING_TOPICS,
                read_version: 0,
                exclusive_last_key: last_key.into(),
            });
            Ok(Ok(BrokerResult::PendingTopics(PendingTopicsPage {
                topics,
                next,
            })))
        }
        BrokerQuery::ListBindings { topic_id, cursor } => {
            let prefix = match topic_id {
                Some(tid) => {
                    let Some(rec) = snap_get::<TopicStateRecord>(snap, &topic_key(*tid))? else {
                        return Ok(Ok(BrokerResult::Bindings(BindingsPage {
                            bindings_revision: counters.bindings_revision,
                            bindings: Vec::new(),
                            next: None,
                        })));
                    };
                    if rec.state != TopicState::Active {
                        return Ok(Ok(BrokerResult::Bindings(BindingsPage {
                            bindings_revision: counters.bindings_revision,
                            bindings: Vec::new(),
                            next: None,
                        })));
                    }
                    binding_gen_prefix(
                        BindingDestinationType::Stream as u8,
                        *tid,
                        rec.active_bindings_gen,
                    )
                }
                None => PREFIX_BINDING.to_vec(),
            };

            let start = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_BINDINGS
                        || c.read_version != counters.bindings_revision
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    next_after(&c.exclusive_last_key)
                }
                None => prefix.clone(),
            };

            let mut bindings = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(&prefix) {
                    break;
                }
                let b: BindingRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
                if topic_id.is_none() && b.destination_type == BindingDestinationType::Stream {
                    // Only return rows belonging to an Active topic's current `active_bindings_gen`.
                    let Some(rec) =
                        snap_get::<TopicStateRecord>(snap, &topic_key(b.destination_id))?
                    else {
                        continue;
                    };
                    if rec.state != TopicState::Active || rec.active_bindings_gen != b.bindings_gen
                    {
                        continue;
                    }
                }
                if bindings.len() >= MAX_BROKER_PAGE_ROWS {
                    has_more = true;
                    break;
                }
                last_key = k.to_vec();
                bindings.push(b);
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_BINDINGS,
                read_version: counters.bindings_revision,
                exclusive_last_key: last_key.into(),
            });
            Ok(Ok(BrokerResult::Bindings(BindingsPage {
                bindings_revision: counters.bindings_revision,
                bindings,
                next,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported topic query".into(),
        })),
    }
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    policy_rec: &BrokerPolicyRecord,
    counters: &mut BrokerCounters,
    op: &BrokerMutation,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match op {
        BrokerMutation::BeginTopic {
            op_id,
            topic_id,
            spec,
        } => {
            if db_get::<TopicStateRecord>(db, &topic_key(*topic_id))?.is_some() {
                return Ok(Err(BrokerError::Exists));
            }
            if let Some(existing_id) = db_get::<Uuid>(db, &topic_name_key(&spec.name))? {
                if let Some(existing) = db_get::<TopicStateRecord>(db, &topic_key(existing_id))? {
                    if existing.state == TopicState::Active {
                        return Ok(Err(BrokerError::TopicAlreadyActive {
                            topic_id: existing.topic_id,
                        }));
                    }
                    return Ok(Err(BrokerError::TopicInProgress {
                        state: existing.state,
                        topic_id: existing.topic_id,
                        op_id: existing.op_id,
                    }));
                }
                return Ok(Err(BrokerError::Exists));
            }

            let provision_seq = counters.next_provision_seq;
            let Some(next_seq) = provision_seq.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "provision_seq counter exhausted".into(),
                }));
            };
            counters.next_provision_seq = next_seq;
            let token = ProvisioningToken {
                namespace_id: policy_rec.namespace_id,
                provision_seq,
            };

            let bindings_gen = spec.staged_bindings_gen.unwrap_or(1);
            let rec = TopicStateRecord {
                topic_id: *topic_id,
                op_id: *op_id,
                token,
                state: TopicState::Provisioning,
                sm_creates_closed: false,
                spec: spec.clone(),
                mqtt_partition_strategy: spec.mqtt_partition_strategy,
                recorded_partitions: 0,
                active_bindings_gen: bindings_gen,
                bindings_version: 1,
                topic_version: 1,
                retired_at_ms: None,
            };
            ops.put(topic_key(*topic_id), &rec)?;
            ops.put(topic_name_key(&spec.name), topic_id)?;

            // Write default binding + inline custom bindings under `bindings_gen`.
            let default_bid = alloc_binding_id(counters)?;
            let default_binding = BindingRecord {
                binding_id: default_bid,
                destination_type: BindingDestinationType::Stream,
                destination_id: *topic_id,
                bindings_gen,
                topic_filter: spec.default_filter.clone(),
                is_default: true,
            };
            ops.put(
                binding_key(
                    BindingDestinationType::Stream as u8,
                    *topic_id,
                    bindings_gen,
                    &spec.default_filter,
                ),
                &default_binding,
            )?;

            for filter in &spec.initial_custom_filters {
                if filter == &spec.default_filter {
                    continue;
                }
                let bid = alloc_binding_id(counters)?;
                let b = BindingRecord {
                    binding_id: bid,
                    destination_type: BindingDestinationType::Stream,
                    destination_id: *topic_id,
                    bindings_gen,
                    topic_filter: filter.clone(),
                    is_default: false,
                };
                ops.put(
                    binding_key(
                        BindingDestinationType::Stream as u8,
                        *topic_id,
                        bindings_gen,
                        filter,
                    ),
                    &b,
                )?;
            }

            Ok(Ok(BrokerResult::BeginTopic(BeginTopicResult {
                topic_id: *topic_id,
                op_id: *op_id,
                token,
                bindings_gen,
                topic_version: 1,
            })))
        }
        BrokerMutation::RecordPartition {
            op_id,
            topic_id,
            partition_idx,
            stream_id,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Provisioning || rec.op_id != *op_id {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if *partition_idx < 0 || *partition_idx >= rec.spec.num_partitions {
                return Ok(Err(BrokerError::Invalid {
                    message: format!("partition_idx {partition_idx} out of range"),
                }));
            }
            let pk = topic_part_key(*topic_id, *partition_idx);
            if let Some(existing_sid) = db_get::<u32>(db, &pk)? {
                if existing_sid == *stream_id {
                    return Ok(Ok(BrokerResult::RecordPartition(RecordPartitionResult {
                        recorded_count: rec.recorded_partitions,
                        topic_version: rec.topic_version,
                    })));
                }
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            let sk = topic_stream_key(*stream_id);
            if let Some((owner_tid, owner_p)) = db_get::<(Uuid, i32)>(db, &sk)?
                && (owner_tid != *topic_id || owner_p != *partition_idx)
            {
                return Ok(Err(BrokerError::Exists));
            }

            rec.recorded_partitions += 1;
            rec.topic_version = rec.topic_version.saturating_add(1);
            ops.put(pk, stream_id)?;
            ops.put(sk, &(*topic_id, *partition_idx))?;
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::RecordPartition(RecordPartitionResult {
                recorded_count: rec.recorded_partitions,
                topic_version: rec.topic_version,
            })))
        }
        BrokerMutation::PublishTopic {
            op_id,
            topic_id,
            bindings_gen,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Provisioning || rec.op_id != *op_id {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if rec.recorded_partitions != rec.spec.num_partitions as u32 {
                return Ok(Err(BrokerError::Invalid {
                    message: format!(
                        "incomplete partitions: recorded {}, expected {}",
                        rec.recorded_partitions, rec.spec.num_partitions
                    ),
                }));
            }
            // Verify default binding exists under `bindings_gen`.
            let def_k = binding_key(
                BindingDestinationType::Stream as u8,
                *topic_id,
                *bindings_gen,
                &rec.spec.default_filter,
            );
            if db_get::<BindingRecord>(db, &def_k)?.is_none() {
                return Ok(Err(BrokerError::Invalid {
                    message: "missing default binding for PublishTopic".into(),
                }));
            }
            rec.state = TopicState::Active;
            rec.active_bindings_gen = *bindings_gen;
            rec.topic_version = rec.topic_version.saturating_add(1);
            counters.topic_visibility_revision =
                counters.topic_visibility_revision.saturating_add(1);
            counters.bindings_revision = counters.bindings_revision.saturating_add(1);
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::PublishTopic(PublishTopicResult {
                topic_version: rec.topic_version,
                topic_visibility_revision: counters.topic_visibility_revision,
                bindings_version: rec.bindings_version,
            })))
        }
        BrokerMutation::ChangeBindings {
            topic_id,
            expected_bindings_version,
            change,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Active {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.bindings_version,
                }));
            }
            if rec.bindings_version != *expected_bindings_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.bindings_version,
                }));
            }
            let dest = BindingDestinationType::Stream as u8;
            match change {
                BindingChange::Set(filters) => {
                    // Delete all non-default rows under current `active_bindings_gen`, then insert new custom rows.
                    let gen_prefix = binding_gen_prefix(dest, *topic_id, rec.active_bindings_gen);
                    for item in db.iterator(IteratorMode::From(&gen_prefix, Direction::Forward)) {
                        let (k, v) = item.map_err(io::Error::other)?;
                        if !k.starts_with(&gen_prefix) {
                            break;
                        }
                        let b: BindingRecord =
                            serde_json::from_slice(&v).map_err(io::Error::other)?;
                        if !b.is_default {
                            ops.delete(k.to_vec());
                        }
                    }
                    for f in filters {
                        if f == &rec.spec.default_filter {
                            continue;
                        }
                        let bid = alloc_binding_id(counters)?;
                        let b = BindingRecord {
                            binding_id: bid,
                            destination_type: BindingDestinationType::Stream,
                            destination_id: *topic_id,
                            bindings_gen: rec.active_bindings_gen,
                            topic_filter: f.clone(),
                            is_default: false,
                        };
                        ops.put(binding_key(dest, *topic_id, rec.active_bindings_gen, f), &b)?;
                    }
                }
                BindingChange::Add(filters) => {
                    for f in filters {
                        if f == &rec.spec.default_filter {
                            continue;
                        }
                        let bk = binding_key(dest, *topic_id, rec.active_bindings_gen, f);
                        if db_get::<BindingRecord>(db, &bk)?.is_some() {
                            continue;
                        }
                        let bid = alloc_binding_id(counters)?;
                        let b = BindingRecord {
                            binding_id: bid,
                            destination_type: BindingDestinationType::Stream,
                            destination_id: *topic_id,
                            bindings_gen: rec.active_bindings_gen,
                            topic_filter: f.clone(),
                            is_default: false,
                        };
                        ops.put(bk, &b)?;
                    }
                }
                BindingChange::Subtract(filters) => {
                    for f in filters {
                        if f == &rec.spec.default_filter {
                            continue;
                        }
                        let bk = binding_key(dest, *topic_id, rec.active_bindings_gen, f);
                        if let Some(existing) = db_get::<BindingRecord>(db, &bk)?
                            && !existing.is_default
                        {
                            ops.delete(bk);
                        }
                    }
                }
                BindingChange::Clear => {
                    let gen_prefix = binding_gen_prefix(dest, *topic_id, rec.active_bindings_gen);
                    for item in db.iterator(IteratorMode::From(&gen_prefix, Direction::Forward)) {
                        let (k, v) = item.map_err(io::Error::other)?;
                        if !k.starts_with(&gen_prefix) {
                            break;
                        }
                        let b: BindingRecord =
                            serde_json::from_slice(&v).map_err(io::Error::other)?;
                        if !b.is_default {
                            ops.delete(k.to_vec());
                        }
                    }
                }
                BindingChange::CommitStaged { bindings_gen } => {
                    // Ensure protected default binding exists under the new generation.
                    let def_k =
                        binding_key(dest, *topic_id, *bindings_gen, &rec.spec.default_filter);
                    if db_get::<BindingRecord>(db, &def_k)?.is_none() {
                        let bid = alloc_binding_id(counters)?;
                        let b = BindingRecord {
                            binding_id: bid,
                            destination_type: BindingDestinationType::Stream,
                            destination_id: *topic_id,
                            bindings_gen: *bindings_gen,
                            topic_filter: rec.spec.default_filter.clone(),
                            is_default: true,
                        };
                        ops.put(def_k, &b)?;
                    }
                    rec.active_bindings_gen = *bindings_gen;
                }
            }

            rec.bindings_version = rec.bindings_version.saturating_add(1);
            rec.topic_version = rec.topic_version.saturating_add(1);
            counters.bindings_revision = counters.bindings_revision.saturating_add(1);
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::ChangeBindings(ChangeBindingsResult {
                topic_version: rec.topic_version,
                active_bindings_gen: rec.active_bindings_gen,
                bindings_version: rec.bindings_version,
            })))
        }
        BrokerMutation::SetPartitionStrategy {
            topic_id,
            expected_topic_version,
            strategy,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Active || rec.topic_version != *expected_topic_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            rec.mqtt_partition_strategy = *strategy;
            rec.topic_version = rec.topic_version.saturating_add(1);
            counters.topic_visibility_revision =
                counters.topic_visibility_revision.saturating_add(1);
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::ChangeBindings(ChangeBindingsResult {
                topic_version: rec.topic_version,
                active_bindings_gen: rec.active_bindings_gen,
                bindings_version: rec.bindings_version,
            })))
        }
        BrokerMutation::AbortTopic {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state == TopicState::Aborting && rec.op_id == *op_id {
                return Ok(Ok(BrokerResult::Ack));
            }
            if rec.state != TopicState::Provisioning
                || rec.op_id != *op_id
                || rec.topic_version != *expected_topic_version
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            rec.state = TopicState::Aborting;
            rec.topic_version = rec.topic_version.saturating_add(1);
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::BeginDelete {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state == TopicState::Deleting && rec.op_id == *op_id {
                return Ok(Ok(BrokerResult::Ack));
            }
            if rec.state != TopicState::Active || rec.topic_version != *expected_topic_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            rec.state = TopicState::Deleting;
            rec.op_id = *op_id;
            rec.topic_version = rec.topic_version.saturating_add(1);
            counters.topic_visibility_revision =
                counters.topic_visibility_revision.saturating_add(1);
            counters.bindings_revision = counters.bindings_revision.saturating_add(1);
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::RecordCreatesClosed {
            op_id,
            topic_id,
            token,
        } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if !matches!(rec.state, TopicState::Aborting | TopicState::Deleting)
                || rec.op_id != *op_id
                || rec.token != *token
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if !rec.sm_creates_closed {
                rec.sm_creates_closed = true;
                rec.topic_version = rec.topic_version.saturating_add(1);
                ops.put(topic_key(*topic_id), &rec)?;
            }
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::RecordStreamRemoved {
            op_id,
            topic_id,
            partition_idx,
            stream_id: _,
        } => {
            let Some(rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if !matches!(rec.state, TopicState::Aborting | TopicState::Deleting)
                || rec.op_id != *op_id
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if !rec.sm_creates_closed {
                return Ok(Err(BrokerError::Invalid {
                    message: "SM creates must be closed before recording stream removal".into(),
                }));
            }
            if *partition_idx < 0 || *partition_idx >= rec.spec.num_partitions {
                return Ok(Err(BrokerError::Invalid {
                    message: "partition_idx out of range".into(),
                }));
            }
            ops.put_raw(topic_removed_key(*topic_id, *partition_idx), Vec::new());
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::PurgeTopicPage {
            op_id,
            topic_id,
            cursor: _,
        } => {
            let Some(rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if !matches!(rec.state, TopicState::Aborting | TopicState::Deleting)
                || rec.op_id != *op_id
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if !rec.sm_creates_closed {
                return Ok(Err(BrokerError::Invalid {
                    message: "SM creates must be closed before purging topic metadata".into(),
                }));
            }
            let budget = MAX_BROKER_PAGE_ROWS as u32;
            let mut offsets_deleted = 0u32;
            let mut bindings_deleted = 0u32;
            let mut partitions_deleted = 0u32;
            let mut more = false;

            let o_prefix = crate::broker::keys::offset_topic_prefix(*topic_id);
            for item in db.iterator(IteratorMode::From(&o_prefix, Direction::Forward)) {
                let (k, _) = item.map_err(io::Error::other)?;
                if !k.starts_with(&o_prefix) {
                    break;
                }
                if offsets_deleted >= budget {
                    more = true;
                    break;
                }
                if let Some((tid, gid, part)) = crate::broker::keys::parse_offset_topic_key(&k) {
                    ops.delete(crate::broker::keys::offset_key(&gid, tid, part));
                }
                ops.delete(k.to_vec());
                offsets_deleted += 1;
            }

            let b_prefix = binding_dest_prefix(BindingDestinationType::Stream as u8, *topic_id);
            for item in db.iterator(IteratorMode::From(&b_prefix, Direction::Forward)) {
                let (k, _) = item.map_err(io::Error::other)?;
                if !k.starts_with(&b_prefix) {
                    break;
                }
                if offsets_deleted + bindings_deleted >= budget {
                    more = true;
                    break;
                }
                ops.delete(k.to_vec());
                bindings_deleted += 1;
            }

            let p_prefix = topic_part_prefix(*topic_id);
            for item in db.iterator(IteratorMode::From(&p_prefix, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(&p_prefix) {
                    break;
                }
                if offsets_deleted + bindings_deleted + partitions_deleted >= budget {
                    more = true;
                    break;
                }
                let sid: u32 = serde_json::from_slice(&v).map_err(io::Error::other)?;
                ops.delete(k.to_vec());
                ops.delete(topic_stream_key(sid));
                partitions_deleted += 1;
            }

            Ok(Ok(BrokerResult::PurgeTopicPage(PurgeTopicPageResult {
                offsets_deleted,
                bindings_deleted,
                partitions_deleted,
                done: !more,
                next: None,
            })))
        }
        BrokerMutation::FinishDelete { op_id, topic_id } => {
            let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(*topic_id))? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state == TopicState::Retired && rec.op_id == *op_id {
                return Ok(Ok(BrokerResult::Ack));
            }
            if !matches!(rec.state, TopicState::Aborting | TopicState::Deleting)
                || rec.op_id != *op_id
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if !rec.sm_creates_closed {
                return Ok(Err(BrokerError::Invalid {
                    message: "SM creates must be closed before FinishDelete".into(),
                }));
            }
            // Verify every partition 0..num_partitions was recorded removed/absent.
            for p in 0..rec.spec.num_partitions {
                if db
                    .get(topic_removed_key(*topic_id, p))
                    .map_err(io::Error::other)?
                    .is_none()
                {
                    return Ok(Err(BrokerError::Invalid {
                        message: format!("partition {p} not yet confirmed removed"),
                    }));
                }
            }
            // Verify bindings and partition manifests were purged.
            let b_prefix = binding_dest_prefix(BindingDestinationType::Stream as u8, *topic_id);
            if let Some(Ok((k, _))) = db
                .iterator(IteratorMode::From(&b_prefix, Direction::Forward))
                .next()
                && k.starts_with(&b_prefix)
            {
                return Ok(Err(BrokerError::Invalid {
                    message: "topic bindings not yet purged".into(),
                }));
            }
            let p_prefix = topic_part_prefix(*topic_id);
            if let Some(Ok((k, _))) = db
                .iterator(IteratorMode::From(&p_prefix, Direction::Forward))
                .next()
                && k.starts_with(&p_prefix)
            {
                return Ok(Err(BrokerError::Invalid {
                    message: "topic partitions not yet purged".into(),
                }));
            }

            // Release the name reservation so a fresh topic may reuse it!
            if let Some(cur_id) = db_get::<Uuid>(db, &topic_name_key(&rec.spec.name))?
                && cur_id == *topic_id
            {
                ops.delete(topic_name_key(&rec.spec.name));
            }
            for p in 0..rec.spec.num_partitions {
                ops.delete(topic_removed_key(*topic_id, p));
            }
            rec.state = TopicState::Retired;
            rec.retired_at_ms = Some(now_ms);
            rec.topic_version = rec.topic_version.saturating_add(1);
            ops.put(topic_key(*topic_id), &rec)?;
            Ok(Ok(BrokerResult::Ack))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported topic mutation".into(),
        })),
    }
}

fn alloc_binding_id(counters: &mut BrokerCounters) -> io::Result<u64> {
    let id = counters.next_binding_id;
    counters.next_binding_id = id
        .checked_add(1)
        .ok_or_else(|| io::Error::other("binding_id counter exhausted"))?;
    Ok(id)
}

fn next_after(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + 1);
    out.extend_from_slice(key);
    out.push(0);
    out
}

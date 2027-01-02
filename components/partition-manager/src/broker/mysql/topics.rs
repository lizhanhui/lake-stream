//! MySQL executor for PM broker topic lifecycle, partition manifests, and split-generation bindings.

use partition_api::broker::{
    BeginTopicResult, BindingChange, BindingDestinationType, BindingRecord, BindingsPage,
    BrokerCursor, BrokerError, BrokerMutation, BrokerQuery, BrokerResult, ChangeBindingsResult,
    MAX_BROKER_PAGE_ROWS, PendingTopicsPage, ProvisioningToken, PublishTopicResult,
    PurgeTopicPageResult, RecordPartitionResult, TopicDescriptor, TopicLookupKey,
    TopicLookupResult, TopicPartitionRecord, TopicSpec, TopicState, TopicWorkRecord, TopicsPage,
};
use sqlx::{MySql, Row, Transaction};
use uuid::Uuid;

use crate::broker::{BrokerCounters, BrokerPolicyRecord};
use crate::{InvalidConfigSnafu, Result};

const CURSOR_SCOPE_TOPICS: u8 = 10;
const CURSOR_SCOPE_PENDING_TOPICS: u8 = 11;
const CURSOR_SCOPE_BINDINGS: u8 = 12;

struct TopicRow {
    topic_id: Uuid,
    op_id: Uuid,
    token: ProvisioningToken,
    state: TopicState,
    sm_creates_closed: bool,
    spec: TopicSpec,
    mqtt_partition_strategy: u8,
    recorded_partitions: u32,
    active_bindings_gen: u64,
    bindings_version: u64,
    topic_version: u64,
}

fn parse_topic_row(row: &sqlx::mysql::MySqlRow) -> Result<TopicRow> {
    let tid_b: Vec<u8> = row.get("topic_id");
    let op_b: Vec<u8> = row.get("op_id");
    let ns_b: Vec<u8> = row.get("namespace_id");
    let spec_raw: Vec<u8> = row.get("spec_json");
    let spec: TopicSpec = serde_json::from_slice(&spec_raw)?;
    let state_raw: u8 = row.get("state");
    let state = TopicState::from_u8(state_raw).ok_or_else(|| {
        InvalidConfigSnafu {
            message: "corrupt pm_broker_topic.state",
        }
        .build()
    })?;
    Ok(TopicRow {
        topic_id: Uuid::from_slice(&tid_b).map_err(|_| {
            InvalidConfigSnafu {
                message: "corrupt pm_broker_topic.topic_id",
            }
            .build()
        })?,
        op_id: Uuid::from_slice(&op_b).map_err(|_| {
            InvalidConfigSnafu {
                message: "corrupt pm_broker_topic.op_id",
            }
            .build()
        })?,
        token: ProvisioningToken {
            namespace_id: Uuid::from_slice(&ns_b).map_err(|_| {
                InvalidConfigSnafu {
                    message: "corrupt pm_broker_topic.namespace_id",
                }
                .build()
            })?,
            provision_seq: row.get("provision_seq"),
        },
        state,
        sm_creates_closed: row.get::<i8, _>("sm_creates_closed") != 0,
        spec,
        mqtt_partition_strategy: row.get("mqtt_partition_strategy"),
        recorded_partitions: row.get("recorded_partitions"),
        active_bindings_gen: row.get("active_bindings_gen"),
        bindings_version: row.get("bindings_version"),
        topic_version: row.get("topic_version"),
    })
}

async fn load_topic_by_id_tx(
    tx: &mut Transaction<'_, MySql>,
    topic_id: Uuid,
    for_update: bool,
) -> Result<Option<TopicRow>> {
    let sql = if for_update {
        "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                bindings_version, topic_version
         FROM pm_broker_topic WHERE topic_id = ? FOR UPDATE"
    } else {
        "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                bindings_version, topic_version
         FROM pm_broker_topic WHERE topic_id = ?"
    };
    let row = sqlx::query(sql)
        .bind(topic_id.as_bytes().as_slice())
        .fetch_optional(&mut **tx)
        .await?;
    row.as_ref().map(parse_topic_row).transpose()
}

async fn load_partitions_tx(
    tx: &mut Transaction<'_, MySql>,
    topic_id: Uuid,
) -> Result<Vec<TopicPartitionRecord>> {
    let rows: Vec<(i32, u32)> = sqlx::query_as(
        "SELECT partition_idx, stream_id FROM pm_broker_partition
         WHERE topic_id = ? ORDER BY partition_idx ASC",
    )
    .bind(topic_id.as_bytes().as_slice())
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(partition_idx, stream_id)| TopicPartitionRecord {
            partition_idx,
            stream_id,
        })
        .collect())
}

async fn load_removed_tx(tx: &mut Transaction<'_, MySql>, topic_id: Uuid) -> Result<Vec<i32>> {
    let rows: Vec<i32> = sqlx::query_scalar(
        "SELECT partition_idx FROM pm_broker_topic_removed_part
         WHERE topic_id = ? ORDER BY partition_idx ASC",
    )
    .bind(topic_id.as_bytes().as_slice())
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows)
}

fn to_descriptor(r: &TopicRow, partitions: Vec<TopicPartitionRecord>) -> TopicDescriptor {
    TopicDescriptor {
        topic_id: r.topic_id,
        name: r.spec.name.clone(),
        num_partitions: r.spec.num_partitions,
        replication_factor: r.spec.replication_factor,
        storage_class: r.spec.storage_class,
        timestamp_type: r.spec.timestamp_type,
        retention_ms: r.spec.retention_ms,
        max_message_bytes: r.spec.max_message_bytes,
        mqtt_partition_strategy: r.mqtt_partition_strategy,
        extent_policy: r.spec.extent_policy,
        state: r.state,
        active_bindings_gen: r.active_bindings_gen,
        bindings_version: r.bindings_version,
        topic_version: r.topic_version,
        partitions,
    }
}

fn to_work(
    r: &TopicRow,
    recorded_partitions: Vec<TopicPartitionRecord>,
    removed_partitions: Vec<i32>,
) -> TopicWorkRecord {
    TopicWorkRecord {
        topic_id: r.topic_id,
        op_id: r.op_id,
        token: r.token,
        state: r.state,
        sm_creates_closed: r.sm_creates_closed,
        spec: r.spec.clone(),
        recorded_partitions,
        removed_partitions,
        topic_version: r.topic_version,
    }
}

pub(super) async fn execute_query(
    tx: &mut Transaction<'_, MySql>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::GetTopic { key } => {
            let row = match key {
                TopicLookupKey::Id(id) => load_topic_by_id_tx(tx, *id, false).await?,
                TopicLookupKey::Name(name) => {
                    let r = sqlx::query(
                        "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                                spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                                bindings_version, topic_version
                         FROM pm_broker_topic WHERE active_name = ?",
                    )
                    .bind(name.as_bytes())
                    .fetch_optional(&mut **tx)
                    .await?;
                    r.as_ref().map(parse_topic_row).transpose()?
                }
            };
            let topic = match row {
                Some(tr) if tr.state == TopicState::Active => {
                    let parts = load_partitions_tx(tx, tr.topic_id).await?;
                    Some(to_descriptor(&tr, parts))
                }
                _ => None,
            };
            Ok(Ok(BrokerResult::TopicLookup(TopicLookupResult {
                topic_visibility_revision: counters.topic_visibility_revision,
                topic,
            })))
        }
        BrokerQuery::ListTopics { cursor } => {
            let after_id: Vec<u8> = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_TOPICS
                        || c.read_version != counters.topic_visibility_revision
                        || c.exclusive_last_key.len() != 16
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    c.exclusive_last_key.to_vec()
                }
                None => vec![0u8; 0],
            };
            let rows = if after_id.is_empty() {
                sqlx::query(
                    "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                            spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                            bindings_version, topic_version
                     FROM pm_broker_topic WHERE state = ?
                     ORDER BY topic_id ASC LIMIT ?",
                )
                .bind(TopicState::Active as u8)
                .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                .fetch_all(&mut **tx)
                .await?
            } else {
                sqlx::query(
                    "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                            spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                            bindings_version, topic_version
                     FROM pm_broker_topic WHERE state = ? AND topic_id > ?
                     ORDER BY topic_id ASC LIMIT ?",
                )
                .bind(TopicState::Active as u8)
                .bind(&after_id)
                .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                .fetch_all(&mut **tx)
                .await?
            };
            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut topics = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                let tr = parse_topic_row(r)?;
                let parts = load_partitions_tx(tx, tr.topic_id).await?;
                topics.push(to_descriptor(&tr, parts));
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_TOPICS,
                read_version: counters.topic_visibility_revision,
                exclusive_last_key: topics.last().unwrap().topic_id.as_bytes().to_vec().into(),
            });
            Ok(Ok(BrokerResult::Topics(TopicsPage {
                topic_visibility_revision: counters.topic_visibility_revision,
                topics,
                next,
            })))
        }
        BrokerQuery::GetTopicWork { topic_id } => {
            let work = match load_topic_by_id_tx(tx, *topic_id, false).await? {
                Some(tr) => {
                    let parts = load_partitions_tx(tx, *topic_id).await?;
                    let removed = load_removed_tx(tx, *topic_id).await?;
                    Some(to_work(&tr, parts, removed))
                }
                None => None,
            };
            Ok(Ok(BrokerResult::TopicWork(work)))
        }
        BrokerQuery::ListPendingTopics { cursor } => {
            let after_id: Vec<u8> = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_PENDING_TOPICS || c.exclusive_last_key.len() != 16 {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    c.exclusive_last_key.to_vec()
                }
                None => Vec::new(),
            };
            let rows = if after_id.is_empty() {
                sqlx::query(
                    "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                            spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                            bindings_version, topic_version
                     FROM pm_broker_topic WHERE state IN (?, ?, ?)
                     ORDER BY topic_id ASC LIMIT ?",
                )
                .bind(TopicState::Provisioning as u8)
                .bind(TopicState::Deleting as u8)
                .bind(TopicState::Aborting as u8)
                .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                .fetch_all(&mut **tx)
                .await?
            } else {
                sqlx::query(
                    "SELECT topic_id, op_id, namespace_id, provision_seq, state, sm_creates_closed,
                            spec_json, mqtt_partition_strategy, recorded_partitions, active_bindings_gen,
                            bindings_version, topic_version
                     FROM pm_broker_topic WHERE state IN (?, ?, ?) AND topic_id > ?
                     ORDER BY topic_id ASC LIMIT ?",
                )
                .bind(TopicState::Provisioning as u8)
                .bind(TopicState::Deleting as u8)
                .bind(TopicState::Aborting as u8)
                .bind(&after_id)
                .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                .fetch_all(&mut **tx)
                .await?
            };
            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut topics = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                let tr = parse_topic_row(r)?;
                let parts = load_partitions_tx(tx, tr.topic_id).await?;
                let removed = load_removed_tx(tx, tr.topic_id).await?;
                topics.push(to_work(&tr, parts, removed));
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_PENDING_TOPICS,
                read_version: 0,
                exclusive_last_key: topics.last().unwrap().topic_id.as_bytes().to_vec().into(),
            });
            Ok(Ok(BrokerResult::PendingTopics(PendingTopicsPage {
                topics,
                next,
            })))
        }
        BrokerQuery::ListBindings { topic_id, cursor } => {
            if let Some(c) = cursor
                && (c.scope != CURSOR_SCOPE_BINDINGS
                    || c.read_version != counters.bindings_revision)
            {
                return Ok(Err(BrokerError::StaleCursor));
            }
            let rows = match topic_id {
                Some(tid) => {
                    let Some(tr) = load_topic_by_id_tx(tx, *tid, false).await? else {
                        return Ok(Ok(BrokerResult::Bindings(BindingsPage {
                            bindings_revision: counters.bindings_revision,
                            bindings: Vec::new(),
                            next: None,
                        })));
                    };
                    if tr.state != TopicState::Active {
                        return Ok(Ok(BrokerResult::Bindings(BindingsPage {
                            bindings_revision: counters.bindings_revision,
                            bindings: Vec::new(),
                            next: None,
                        })));
                    }
                    let after_filter: &[u8] = cursor
                        .as_ref()
                        .map_or(&[][..], |c| c.exclusive_last_key.as_ref());
                    if cursor.is_none() {
                        sqlx::query(
                            "SELECT binding_id, destination_type, destination_id, bindings_gen, topic_filter, is_default
                             FROM pm_broker_binding
                             WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?
                             ORDER BY topic_filter ASC LIMIT ?",
                        )
                        .bind(BindingDestinationType::Stream as u8)
                        .bind(tid.as_bytes().as_slice())
                        .bind(tr.active_bindings_gen)
                        .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                        .fetch_all(&mut **tx)
                        .await?
                    } else {
                        sqlx::query(
                            "SELECT binding_id, destination_type, destination_id, bindings_gen, topic_filter, is_default
                             FROM pm_broker_binding
                             WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?
                               AND topic_filter > ?
                             ORDER BY topic_filter ASC LIMIT ?",
                        )
                        .bind(BindingDestinationType::Stream as u8)
                        .bind(tid.as_bytes().as_slice())
                        .bind(tr.active_bindings_gen)
                        .bind(after_filter)
                        .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                        .fetch_all(&mut **tx)
                        .await?
                    }
                }
                None => {
                    sqlx::query(
                        "SELECT b.binding_id, b.destination_type, b.destination_id, b.bindings_gen,
                                b.topic_filter, b.is_default
                         FROM pm_broker_binding b
                         JOIN pm_broker_topic t
                           ON b.destination_type = 1
                          AND t.topic_id = b.destination_id
                          AND t.state = ?
                          AND t.active_bindings_gen = b.bindings_gen
                         ORDER BY b.destination_type ASC, b.destination_id ASC, b.bindings_gen ASC, b.topic_filter ASC
                         LIMIT ?",
                    )
                    .bind(TopicState::Active as u8)
                    .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
            };
            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut bindings = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                let dest_raw: u8 = r.get("destination_type");
                let dest_id_b: Vec<u8> = r.get("destination_id");
                let filter_b: Vec<u8> = r.get("topic_filter");
                bindings.push(BindingRecord {
                    binding_id: r.get("binding_id"),
                    destination_type: BindingDestinationType::from_u8(dest_raw)
                        .unwrap_or(BindingDestinationType::Stream),
                    destination_id: Uuid::from_slice(&dest_id_b).map_err(|_| {
                        InvalidConfigSnafu {
                            message: "corrupt pm_broker_binding.destination_id",
                        }
                        .build()
                    })?,
                    bindings_gen: r.get("bindings_gen"),
                    topic_filter: String::from_utf8(filter_b).unwrap_or_default(),
                    is_default: r.get::<i8, _>("is_default") != 0,
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_BINDINGS,
                read_version: counters.bindings_revision,
                exclusive_last_key: bindings
                    .last()
                    .unwrap()
                    .topic_filter
                    .as_bytes()
                    .to_vec()
                    .into(),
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

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    policy_rec: &BrokerPolicyRecord,
    counters: &mut BrokerCounters,
    op: &BrokerMutation,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match op {
        BrokerMutation::BeginTopic {
            op_id,
            topic_id,
            spec,
        } => {
            if load_topic_by_id_tx(tx, *topic_id, true).await?.is_some() {
                return Ok(Err(BrokerError::Exists));
            }
            let existing_by_name = sqlx::query(
                "SELECT topic_id, op_id, state FROM pm_broker_topic WHERE active_name = ? FOR UPDATE",
            )
            .bind(spec.name.as_bytes())
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(r) = existing_by_name {
                let ex_tid = Uuid::from_slice(&r.get::<Vec<u8>, _>("topic_id")).unwrap();
                let ex_op = Uuid::from_slice(&r.get::<Vec<u8>, _>("op_id")).unwrap();
                let st = TopicState::from_u8(r.get::<u8, _>("state"))
                    .unwrap_or(TopicState::Provisioning);
                if st == TopicState::Active {
                    return Ok(Err(BrokerError::TopicAlreadyActive { topic_id: ex_tid }));
                }
                return Ok(Err(BrokerError::TopicInProgress {
                    state: st,
                    topic_id: ex_tid,
                    op_id: ex_op,
                }));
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
            let spec_json = serde_json::to_vec(spec)?;

            sqlx::query(
                "INSERT INTO pm_broker_topic
                 (topic_id, topic_name, active_name, state, op_id, namespace_id, provision_seq,
                  sm_creates_closed, spec_json, mqtt_partition_strategy, recorded_partitions,
                  active_bindings_gen, bindings_version, topic_version)
                 VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, 1, 1)",
            )
            .bind(topic_id.as_bytes().as_slice())
            .bind(spec.name.as_bytes())
            .bind(spec.name.as_bytes())
            .bind(TopicState::Provisioning as u8)
            .bind(op_id.as_bytes().as_slice())
            .bind(token.namespace_id.as_bytes().as_slice())
            .bind(token.provision_seq)
            .bind(&spec_json)
            .bind(spec.mqtt_partition_strategy)
            .bind(bindings_gen)
            .execute(&mut **tx)
            .await?;

            let default_bid = alloc_binding_id(counters);
            sqlx::query(
                "INSERT INTO pm_broker_binding
                 (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                 VALUES (?, ?, ?, ?, ?, 1)",
            )
            .bind(BindingDestinationType::Stream as u8)
            .bind(topic_id.as_bytes().as_slice())
            .bind(bindings_gen)
            .bind(spec.default_filter.as_bytes())
            .bind(default_bid)
            .execute(&mut **tx)
            .await?;

            for filter in &spec.initial_custom_filters {
                if filter == &spec.default_filter {
                    continue;
                }
                let bid = alloc_binding_id(counters);
                sqlx::query(
                    "INSERT IGNORE INTO pm_broker_binding
                     (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                     VALUES (?, ?, ?, ?, ?, 0)",
                )
                .bind(BindingDestinationType::Stream as u8)
                .bind(topic_id.as_bytes().as_slice())
                .bind(bindings_gen)
                .bind(filter.as_bytes())
                .bind(bid)
                .execute(&mut **tx)
                .await?;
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
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
            let existing: Option<u32> = sqlx::query_scalar(
                "SELECT stream_id FROM pm_broker_partition
                 WHERE topic_id = ? AND partition_idx = ? FOR UPDATE",
            )
            .bind(topic_id.as_bytes().as_slice())
            .bind(*partition_idx)
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(sid) = existing {
                if sid == *stream_id {
                    return Ok(Ok(BrokerResult::RecordPartition(RecordPartitionResult {
                        recorded_count: rec.recorded_partitions,
                        topic_version: rec.topic_version,
                    })));
                }
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            let dup_stream: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT topic_id FROM pm_broker_partition WHERE stream_id = ? FOR SHARE",
            )
            .bind(*stream_id)
            .fetch_optional(&mut **tx)
            .await?;
            if dup_stream.is_some() {
                return Ok(Err(BrokerError::Exists));
            }
            sqlx::query(
                "INSERT INTO pm_broker_partition (topic_id, partition_idx, stream_id)
                 VALUES (?, ?, ?)",
            )
            .bind(topic_id.as_bytes().as_slice())
            .bind(*partition_idx)
            .bind(*stream_id)
            .execute(&mut **tx)
            .await?;
            let new_count = rec.recorded_partitions + 1;
            let new_ver = rec.topic_version.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic SET recorded_partitions = ?, topic_version = ?
                 WHERE topic_id = ?",
            )
            .bind(new_count)
            .bind(new_ver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::RecordPartition(RecordPartitionResult {
                recorded_count: new_count,
                topic_version: new_ver,
            })))
        }
        BrokerMutation::PublishTopic {
            op_id,
            topic_id,
            bindings_gen,
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Provisioning || rec.op_id != *op_id {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            if rec.recorded_partitions != rec.spec.num_partitions as u32 {
                return Ok(Err(BrokerError::Invalid {
                    message: "incomplete partitions for PublishTopic".into(),
                }));
            }
            let has_default: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM pm_broker_binding
                 WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?
                   AND topic_filter = ? AND is_default = 1",
            )
            .bind(BindingDestinationType::Stream as u8)
            .bind(topic_id.as_bytes().as_slice())
            .bind(*bindings_gen)
            .bind(rec.spec.default_filter.as_bytes())
            .fetch_optional(&mut **tx)
            .await?;
            if has_default.is_none() {
                return Ok(Err(BrokerError::Invalid {
                    message: "missing default binding for PublishTopic".into(),
                }));
            }
            let new_ver = rec.topic_version.saturating_add(1);
            counters.topic_visibility_revision =
                counters.topic_visibility_revision.saturating_add(1);
            counters.bindings_revision = counters.bindings_revision.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic
                 SET state = ?, active_bindings_gen = ?, topic_version = ?
                 WHERE topic_id = ?",
            )
            .bind(TopicState::Active as u8)
            .bind(*bindings_gen)
            .bind(new_ver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::PublishTopic(PublishTopicResult {
                topic_version: new_ver,
                topic_visibility_revision: counters.topic_visibility_revision,
                bindings_version: rec.bindings_version,
            })))
        }
        BrokerMutation::ChangeBindings {
            topic_id,
            expected_bindings_version,
            change,
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Active || rec.bindings_version != *expected_bindings_version
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.bindings_version,
                }));
            }
            let dest = BindingDestinationType::Stream as u8;
            let mut new_gen = rec.active_bindings_gen;
            match change {
                BindingChange::Set(filters) => {
                    sqlx::query(
                        "DELETE FROM pm_broker_binding
                         WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ? AND is_default = 0",
                    )
                    .bind(dest)
                    .bind(topic_id.as_bytes().as_slice())
                    .bind(rec.active_bindings_gen)
                    .execute(&mut **tx)
                    .await?;
                    for f in filters {
                        if f == &rec.spec.default_filter {
                            continue;
                        }
                        let bid = alloc_binding_id(counters);
                        sqlx::query(
                            "INSERT IGNORE INTO pm_broker_binding
                             (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                             VALUES (?, ?, ?, ?, ?, 0)",
                        )
                        .bind(dest)
                        .bind(topic_id.as_bytes().as_slice())
                        .bind(rec.active_bindings_gen)
                        .bind(f.as_bytes())
                        .bind(bid)
                        .execute(&mut **tx)
                        .await?;
                    }
                }
                BindingChange::Add(filters) => {
                    for f in filters {
                        if f == &rec.spec.default_filter {
                            continue;
                        }
                        let bid = alloc_binding_id(counters);
                        sqlx::query(
                            "INSERT IGNORE INTO pm_broker_binding
                             (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                             VALUES (?, ?, ?, ?, ?, 0)",
                        )
                        .bind(dest)
                        .bind(topic_id.as_bytes().as_slice())
                        .bind(rec.active_bindings_gen)
                        .bind(f.as_bytes())
                        .bind(bid)
                        .execute(&mut **tx)
                        .await?;
                    }
                }
                BindingChange::Subtract(filters) => {
                    for f in filters {
                        if f == &rec.spec.default_filter {
                            continue;
                        }
                        sqlx::query(
                            "DELETE FROM pm_broker_binding
                             WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ?
                               AND topic_filter = ? AND is_default = 0",
                        )
                        .bind(dest)
                        .bind(topic_id.as_bytes().as_slice())
                        .bind(rec.active_bindings_gen)
                        .bind(f.as_bytes())
                        .execute(&mut **tx)
                        .await?;
                    }
                }
                BindingChange::Clear => {
                    sqlx::query(
                        "DELETE FROM pm_broker_binding
                         WHERE destination_type = ? AND destination_id = ? AND bindings_gen = ? AND is_default = 0",
                    )
                    .bind(dest)
                    .bind(topic_id.as_bytes().as_slice())
                    .bind(rec.active_bindings_gen)
                    .execute(&mut **tx)
                    .await?;
                }
                BindingChange::CommitStaged { bindings_gen } => {
                    let bid = alloc_binding_id(counters);
                    sqlx::query(
                        "INSERT IGNORE INTO pm_broker_binding
                         (destination_type, destination_id, bindings_gen, topic_filter, binding_id, is_default)
                         VALUES (?, ?, ?, ?, ?, 1)",
                    )
                    .bind(dest)
                    .bind(topic_id.as_bytes().as_slice())
                    .bind(*bindings_gen)
                    .bind(rec.spec.default_filter.as_bytes())
                    .bind(bid)
                    .execute(&mut **tx)
                    .await?;
                    new_gen = *bindings_gen;
                }
            }
            let new_bver = rec.bindings_version.saturating_add(1);
            let new_tver = rec.topic_version.saturating_add(1);
            counters.bindings_revision = counters.bindings_revision.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic
                 SET active_bindings_gen = ?, bindings_version = ?, topic_version = ?
                 WHERE topic_id = ?",
            )
            .bind(new_gen)
            .bind(new_bver)
            .bind(new_tver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::ChangeBindings(ChangeBindingsResult {
                topic_version: new_tver,
                active_bindings_gen: new_gen,
                bindings_version: new_bver,
            })))
        }
        BrokerMutation::SetPartitionStrategy {
            topic_id,
            expected_topic_version,
            strategy,
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.state != TopicState::Active || rec.topic_version != *expected_topic_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: rec.topic_version,
                }));
            }
            let new_ver = rec.topic_version.saturating_add(1);
            counters.topic_visibility_revision =
                counters.topic_visibility_revision.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic SET mqtt_partition_strategy = ?, topic_version = ?
                 WHERE topic_id = ?",
            )
            .bind(*strategy)
            .bind(new_ver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::ChangeBindings(ChangeBindingsResult {
                topic_version: new_ver,
                active_bindings_gen: rec.active_bindings_gen,
                bindings_version: rec.bindings_version,
            })))
        }
        BrokerMutation::AbortTopic {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
            let new_ver = rec.topic_version.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic SET state = ?, topic_version = ? WHERE topic_id = ?",
            )
            .bind(TopicState::Aborting as u8)
            .bind(new_ver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::BeginDelete {
            op_id,
            topic_id,
            expected_topic_version,
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
            let new_ver = rec.topic_version.saturating_add(1);
            counters.topic_visibility_revision =
                counters.topic_visibility_revision.saturating_add(1);
            counters.bindings_revision = counters.bindings_revision.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic SET state = ?, op_id = ?, topic_version = ?
                 WHERE topic_id = ?",
            )
            .bind(TopicState::Deleting as u8)
            .bind(op_id.as_bytes().as_slice())
            .bind(new_ver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::RecordCreatesClosed {
            op_id,
            topic_id,
            token,
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
                let new_ver = rec.topic_version.saturating_add(1);
                sqlx::query(
                    "UPDATE pm_broker_topic SET sm_creates_closed = 1, topic_version = ?
                     WHERE topic_id = ?",
                )
                .bind(new_ver)
                .bind(topic_id.as_bytes().as_slice())
                .execute(&mut **tx)
                .await?;
            }
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::RecordStreamRemoved {
            op_id,
            topic_id,
            partition_idx,
            ..
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
            sqlx::query(
                "INSERT IGNORE INTO pm_broker_topic_removed_part (topic_id, partition_idx)
                 VALUES (?, ?)",
            )
            .bind(topic_id.as_bytes().as_slice())
            .bind(*partition_idx)
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::PurgeTopicPage {
            op_id, topic_id, ..
        } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
            let o_res =
                sqlx::query("DELETE FROM pm_broker_committed_offset WHERE topic_id = ? LIMIT ?")
                    .bind(topic_id.as_bytes().as_slice())
                    .bind(MAX_BROKER_PAGE_ROWS as i64)
                    .execute(&mut **tx)
                    .await?;
            let offsets_deleted = o_res.rows_affected() as u32;

            let b_res = sqlx::query(
                "DELETE FROM pm_broker_binding
                 WHERE destination_type = ? AND destination_id = ? LIMIT ?",
            )
            .bind(BindingDestinationType::Stream as u8)
            .bind(topic_id.as_bytes().as_slice())
            .bind(MAX_BROKER_PAGE_ROWS as i64)
            .execute(&mut **tx)
            .await?;
            let bindings_deleted = b_res.rows_affected() as u32;

            let p_res = sqlx::query("DELETE FROM pm_broker_partition WHERE topic_id = ? LIMIT ?")
                .bind(topic_id.as_bytes().as_slice())
                .bind(MAX_BROKER_PAGE_ROWS as i64)
                .execute(&mut **tx)
                .await?;
            let partitions_deleted = p_res.rows_affected() as u32;

            let remaining_o: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pm_broker_committed_offset WHERE topic_id = ?",
            )
            .bind(topic_id.as_bytes().as_slice())
            .fetch_one(&mut **tx)
            .await?;
            let remaining_b: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pm_broker_binding
                 WHERE destination_type = ? AND destination_id = ?",
            )
            .bind(BindingDestinationType::Stream as u8)
            .bind(topic_id.as_bytes().as_slice())
            .fetch_one(&mut **tx)
            .await?;
            let remaining_p: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM pm_broker_partition WHERE topic_id = ?")
                    .bind(topic_id.as_bytes().as_slice())
                    .fetch_one(&mut **tx)
                    .await?;

            Ok(Ok(BrokerResult::PurgeTopicPage(PurgeTopicPageResult {
                offsets_deleted,
                bindings_deleted,
                partitions_deleted,
                done: remaining_o == 0 && remaining_b == 0 && remaining_p == 0,
                next: None,
            })))
        }
        BrokerMutation::FinishDelete { op_id, topic_id } => {
            let Some(rec) = load_topic_by_id_tx(tx, *topic_id, true).await? else {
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
            let removed_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pm_broker_topic_removed_part WHERE topic_id = ?",
            )
            .bind(topic_id.as_bytes().as_slice())
            .fetch_one(&mut **tx)
            .await?;
            if removed_count < rec.spec.num_partitions as i64 {
                return Ok(Err(BrokerError::Invalid {
                    message: "not all partitions confirmed removed before FinishDelete".into(),
                }));
            }
            let rem_b: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pm_broker_binding
                 WHERE destination_type = ? AND destination_id = ?",
            )
            .bind(BindingDestinationType::Stream as u8)
            .bind(topic_id.as_bytes().as_slice())
            .fetch_one(&mut **tx)
            .await?;
            let rem_p: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM pm_broker_partition WHERE topic_id = ?")
                    .bind(topic_id.as_bytes().as_slice())
                    .fetch_one(&mut **tx)
                    .await?;
            if rem_b > 0 || rem_p > 0 {
                return Ok(Err(BrokerError::Invalid {
                    message: "topic metadata not yet purged before FinishDelete".into(),
                }));
            }

            sqlx::query("DELETE FROM pm_broker_topic_removed_part WHERE topic_id = ?")
                .bind(topic_id.as_bytes().as_slice())
                .execute(&mut **tx)
                .await?;
            let new_ver = rec.topic_version.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_topic
                 SET state = ?, active_name = NULL, retired_at_ms = ?, topic_version = ?
                 WHERE topic_id = ?",
            )
            .bind(TopicState::Retired as u8)
            .bind(now_ms)
            .bind(new_ver)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::Ack))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported topic mutation".into(),
        })),
    }
}

fn alloc_binding_id(counters: &mut BrokerCounters) -> u64 {
    let id = counters.next_binding_id;
    counters.next_binding_id = id.saturating_add(1);
    id
}

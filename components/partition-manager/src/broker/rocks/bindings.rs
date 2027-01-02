//! RocksDB binding query and mutation helpers split out of `topics.rs`.

use std::io;

use partition_api::broker::{
    BindingChange, BindingDestinationType, BindingRecord, BindingsPage, BrokerCursor, BrokerError,
    BrokerResult, ChangeBindingsResult, MAX_BROKER_PAGE_ROWS, TopicState,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};
use uuid::Uuid;

const CURSOR_SCOPE_BINDINGS: u8 = 12;

use super::topics::{TopicStateRecord, alloc_binding_id, next_after};
use super::{BatchOps, db_get, snap_get};
use crate::broker::BrokerCounters;
use crate::broker::keys::{PREFIX_BINDING, binding_gen_prefix, binding_key, topic_key};

pub(super) fn list_bindings(
    snap: &SnapshotWithThreadMode<'_, DB>,
    counters: &BrokerCounters,
    topic_id: Option<Uuid>,
    cursor: Option<&BrokerCursor>,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let prefix = match topic_id {
        Some(tid) => {
            let Some(rec) = snap_get::<TopicStateRecord>(snap, &topic_key(tid))? else {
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
                tid,
                rec.active_bindings_gen,
            )
        }
        None => PREFIX_BINDING.to_vec(),
    };

    let start = match cursor {
        Some(c) => {
            if c.scope != CURSOR_SCOPE_BINDINGS || c.read_version != counters.bindings_revision {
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
            let Some(rec) = snap_get::<TopicStateRecord>(snap, &topic_key(b.destination_id))?
            else {
                continue;
            };
            if rec.state != TopicState::Active || rec.active_bindings_gen != b.bindings_gen {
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

#[allow(clippy::too_many_arguments)]
pub(super) fn change_bindings(
    db: &DB,
    ops: &mut BatchOps,
    counters: &mut BrokerCounters,
    caller: &partition_api::broker::BrokerCaller,
    topic_id: Uuid,
    expected_bindings_version: u64,
    change: &BindingChange,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let Some(mut rec) = db_get::<TopicStateRecord>(db, &topic_key(topic_id))? else {
        return Ok(Err(BrokerError::NotFound));
    };
    if rec.state != TopicState::Active {
        return Ok(Err(BrokerError::Conflict {
            current_version: rec.bindings_version,
        }));
    }
    if rec.bindings_version != expected_bindings_version {
        return Ok(Err(BrokerError::Conflict {
            current_version: rec.bindings_version,
        }));
    }
    let dest = BindingDestinationType::Stream as u8;
    match change {
        BindingChange::Set(filters) => {
            // Delete all non-default rows under current `active_bindings_gen`, then insert new custom rows.
            let gen_prefix = binding_gen_prefix(dest, topic_id, rec.active_bindings_gen);
            for item in db.iterator(IteratorMode::From(&gen_prefix, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(&gen_prefix) {
                    break;
                }
                let b: BindingRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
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
                    destination_id: topic_id,
                    bindings_gen: rec.active_bindings_gen,
                    topic_filter: f.clone(),
                    is_default: false,
                };
                ops.put(binding_key(dest, topic_id, rec.active_bindings_gen, f), &b)?;
            }
        }
        BindingChange::Add(filters) => {
            for f in filters {
                if f == &rec.spec.default_filter {
                    continue;
                }
                let bk = binding_key(dest, topic_id, rec.active_bindings_gen, f);
                if db_get::<BindingRecord>(db, &bk)?.is_some() {
                    continue;
                }
                let bid = alloc_binding_id(counters)?;
                let b = BindingRecord {
                    binding_id: bid,
                    destination_type: BindingDestinationType::Stream,
                    destination_id: topic_id,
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
                let bk = binding_key(dest, topic_id, rec.active_bindings_gen, f);
                if let Some(existing) = db_get::<BindingRecord>(db, &bk)?
                    && !existing.is_default
                {
                    ops.delete(bk);
                }
            }
        }
        BindingChange::Clear => {
            let gen_prefix = binding_gen_prefix(dest, topic_id, rec.active_bindings_gen);
            for item in db.iterator(IteratorMode::From(&gen_prefix, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(&gen_prefix) {
                    break;
                }
                let b: BindingRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
                if !b.is_default {
                    ops.delete(k.to_vec());
                }
            }
        }
        BindingChange::CommitStaged { bindings_gen } => {
            if let Err(e) = super::staging::claim_sealed_binding_generation(
                db,
                ops,
                caller,
                topic_id,
                *bindings_gen,
                false,
                None,
                expected_bindings_version,
                &rec.spec.default_filter,
                now_ms,
            )? {
                return Ok(Err(e));
            }
            let old_gen = rec.active_bindings_gen;
            rec.active_bindings_gen = *bindings_gen;
            if old_gen != *bindings_gen {
                super::staging::delete_generation_bindings(db, ops, topic_id, old_gen)?;
            }
        }
    }

    rec.bindings_version = rec.bindings_version.saturating_add(1);
    rec.topic_version = rec.topic_version.saturating_add(1);
    counters.bindings_revision = counters.bindings_revision.saturating_add(1);
    ops.put(topic_key(topic_id), &rec)?;
    Ok(Ok(BrokerResult::ChangeBindings(ChangeBindingsResult {
        topic_version: rec.topic_version,
        active_bindings_gen: rec.active_bindings_gen,
        bindings_version: rec.bindings_version,
    })))
}

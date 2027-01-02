//! MySQL binding query and mutation helpers split out of `topics.rs`.

use partition_api::broker::{
    BindingChange, BindingDestinationType, BindingRecord, BindingsPage, BrokerCursor, BrokerError,
    BrokerResult, ChangeBindingsResult, MAX_BROKER_PAGE_ROWS, TopicState,
};
use sqlx::{MySql, Row, Transaction};
use uuid::Uuid;

const CURSOR_SCOPE_BINDINGS: u8 = 12;

use super::topics::{alloc_binding_id, load_topic_by_id_tx};
use crate::broker::BrokerCounters;
use crate::{InvalidConfigSnafu, Result};

pub(super) async fn list_bindings(
    tx: &mut Transaction<'_, MySql>,
    counters: &BrokerCounters,
    topic_id: Option<Uuid>,
    cursor: Option<&BrokerCursor>,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    if let Some(c) = cursor
        && (c.scope != CURSOR_SCOPE_BINDINGS || c.read_version != counters.bindings_revision)
    {
        return Ok(Err(BrokerError::StaleCursor));
    }
    let rows = match topic_id {
        Some(tid) => {
            let Some(tr) = load_topic_by_id_tx(tx, tid, false).await? else {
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
            let after_filter: &[u8] = cursor.map_or(&[][..], |c| c.exclusive_last_key.as_ref());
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn change_bindings(
    tx: &mut Transaction<'_, MySql>,
    counters: &mut BrokerCounters,
    caller: &partition_api::broker::BrokerCaller,
    topic_id: Uuid,
    expected_bindings_version: u64,
    change: &BindingChange,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let Some(rec) = load_topic_by_id_tx(tx, topic_id, true).await? else {
        return Ok(Err(BrokerError::NotFound));
    };
    if rec.state != TopicState::Active || rec.bindings_version != expected_bindings_version {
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
            if let Err(e) = super::staging::claim_sealed_binding_generation_tx(
                tx,
                caller,
                topic_id,
                *bindings_gen,
                false,
                None,
                expected_bindings_version,
                &rec.spec.default_filter,
                now_ms,
            )
            .await?
            {
                return Ok(Err(e));
            }
            let old_gen = rec.active_bindings_gen;
            new_gen = *bindings_gen;
            if old_gen != new_gen {
                super::staging::delete_generation_bindings_tx(tx, topic_id, old_gen).await?;
            }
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

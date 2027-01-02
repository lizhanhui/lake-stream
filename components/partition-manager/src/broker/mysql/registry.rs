//! MySQL executor for PM broker registry, clock, liveness, and incarnation-death operations.

use std::time::Duration;

use partition_api::broker::{
    BootStatus, BrokerAdvertisement, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerNodeRecord, BrokerNodeState, BrokerPolicyResult, BrokerQuery,
    BrokerResult, CollectDeathsResult, DEATH_GC_MIN_AGE_MS, DeathAndNowResult, DeathCandidate,
    DeathCandidatesPage, DeathReason, LivePeersPage, MAX_BROKER_PAGE_ROWS, Peer, RegisterOutcome,
    RegistrationStatus, RenewOutcome, RouteCleanupState,
};
use sqlx::{Connection, MySql, MySqlPool, Row, Transaction};
use uuid::Uuid;

use super::{
    checkout_repeatable_read, fence_leadership_shared, load_counters_tx, load_policy_tx,
    recheck_leadership_before_commit, save_counters_tx,
};
use crate::broker::{BrokerCounters, BrokerPolicyRecord, is_peer_expired};
use crate::{InvalidConfigSnafu, Result};

const CURSOR_SCOPE_LIVE_PEERS: u8 = 1;
const CURSOR_SCOPE_DEATH_CANDIDATES: u8 = 2;

fn decode_node_row(row: &sqlx::mysql::MySqlRow) -> Result<BrokerNodeRecord> {
    let boot_bytes: Vec<u8> = row.get("boot_id");
    let boot_id = Uuid::from_slice(&boot_bytes).map_err(|_| {
        InvalidConfigSnafu {
            message: "corrupt pm_broker_node.boot_id",
        }
        .build()
    })?;
    let host_bytes: Vec<u8> = row.get("host");
    let ps_bytes: Vec<u8> = row.get("ps_endpoint");
    let rack_bytes: Vec<u8> = row.get("rack");
    let state_raw: u8 = row.get("state");
    let state = BrokerNodeState::from_u8(state_raw).unwrap_or(BrokerNodeState::Dead);
    Ok(BrokerNodeRecord {
        peer: Peer {
            broker_id: row.get("broker_id"),
            incarnation_id: row.get("incarnation_id"),
        },
        boot_id,
        advertisement: BrokerAdvertisement {
            host: String::from_utf8(host_bytes).unwrap_or_default(),
            kafka_port: row.get("kafka_port"),
            mqtt_port: row.get("mqtt_port"),
            mesh_port: row.get("mesh_port"),
            ps_endpoint: String::from_utf8(ps_bytes).unwrap_or_default(),
            sqs_enabled: row.get::<i8, _>("sqs_enabled") != 0,
            rack: String::from_utf8(rack_bytes).unwrap_or_default(),
        },
        state,
        last_renewal_ms: row.get("last_renewal_ms"),
        renewal_seq: row.get("renewal_seq"),
        last_kafka_join_epoch: row.get("last_kafka_join_epoch"),
    })
}

async fn load_node_tx(
    tx: &mut Transaction<'_, MySql>,
    broker_id: i32,
    for_update: bool,
) -> Result<Option<BrokerNodeRecord>> {
    let sql = if for_update {
        "SELECT broker_id, incarnation_id, boot_id, host, kafka_port, mqtt_port, mesh_port,
                ps_endpoint, sqs_enabled, rack, state, last_renewal_ms, renewal_seq,
                last_kafka_join_epoch
         FROM pm_broker_node WHERE broker_id = ? FOR UPDATE"
    } else {
        "SELECT broker_id, incarnation_id, boot_id, host, kafka_port, mqtt_port, mesh_port,
                ps_endpoint, sqs_enabled, rack, state, last_renewal_ms, renewal_seq,
                last_kafka_join_epoch
         FROM pm_broker_node WHERE broker_id = ?"
    };
    let row = sqlx::query(sql)
        .bind(broker_id)
        .fetch_optional(&mut **tx)
        .await?;
    row.as_ref().map(decode_node_row).transpose()
}

pub(super) async fn settle_due_expiries_if_needed(
    pool: &MySqlPool,
    candidate: Uuid,
    stmt_timeout: Duration,
    max_count: u32,
) -> Result<()> {
    let mut conn = checkout_repeatable_read(pool, stmt_timeout).await?;
    let mut tx = conn.begin().await?;
    let (term, db_now_ms) = fence_leadership_shared(&mut tx, candidate).await?;
    let policy_rec = load_policy_tx(&mut tx).await?;
    let mut counters = load_counters_tx(&mut tx, false).await?;
    let eval_now = db_now_ms.max(counters.time_floor_ms);
    let cutoff = eval_now.saturating_sub(
        policy_rec
            .policy
            .broker_ttl_ms
            .saturating_add(policy_rec.policy.max_clock_error_ms.saturating_mul(2)),
    );

    let due_ids: Vec<i32> = sqlx::query_scalar(
        "SELECT broker_id FROM pm_broker_node
         WHERE state = ? AND last_renewal_ms < ?
         ORDER BY broker_id ASC LIMIT ?",
    )
    .bind(BrokerNodeState::Alive as u8)
    .bind(cutoff)
    .bind(max_count as i64)
    .fetch_all(&mut *tx)
    .await?;

    if due_ids.is_empty() {
        let _ = tx.rollback().await;
        return Ok(());
    }
    let _ = tx.rollback().await;

    // Settle in a dedicated write transaction acquiring exclusive locks in canonical order.
    let mut wtx = conn.begin().await?;
    let (wterm, wnow) = fence_leadership_shared(&mut wtx, candidate).await?;
    if wterm != term {
        let _ = wtx.rollback().await;
        return Ok(());
    }
    counters = load_counters_tx(&mut wtx, true).await?;
    let now_ms = wnow.max(counters.time_floor_ms);
    let mut changed = false;
    for id in due_ids {
        let Some(node) = load_node_tx(&mut wtx, id, true).await? else {
            continue;
        };
        if node.state != BrokerNodeState::Alive
            || !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
        {
            continue;
        }
        sqlx::query("UPDATE pm_broker_node SET state = ? WHERE broker_id = ?")
            .bind(BrokerNodeState::Dead as u8)
            .bind(id)
            .execute(&mut *wtx)
            .await?;
        let cleanup_state = if node.advertisement.mqtt_port != 0 {
            RouteCleanupState::Pending
        } else {
            RouteCleanupState::NotApplicable
        };
        sqlx::query(
            "INSERT IGNORE INTO pm_broker_incarnation_death
             (broker_id, incarnation_id, died_at_ms, reason, route_cleanup_state)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(node.peer.broker_id)
        .bind(node.peer.incarnation_id)
        .bind(now_ms)
        .bind(DeathReason::Expired as u8)
        .bind(cleanup_state as u8)
        .execute(&mut *wtx)
        .await?;
        counters.membership_epoch = counters.membership_epoch.saturating_add(1);
        if node.advertisement.kafka_port != 0 {
            counters.kafka_epoch = counters.kafka_epoch.saturating_add(1);
        }
        changed = true;
    }
    if changed {
        counters.time_floor_ms = now_ms;
        save_counters_tx(&mut wtx, &counters).await?;
        recheck_leadership_before_commit(&mut wtx, candidate, wterm).await?;
        wtx.commit().await?;
    } else {
        let _ = wtx.rollback().await;
    }
    Ok(())
}

pub(super) async fn execute_query(
    tx: &mut Transaction<'_, MySql>,
    policy_rec: &BrokerPolicyRecord,
    counters: &BrokerCounters,
    query: &BrokerQuery,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::GetBrokerPolicy => Ok(Ok(BrokerResult::BrokerPolicy(BrokerPolicyResult {
            policy: policy_rec.policy.clone(),
            now_ms,
            membership_epoch: counters.membership_epoch,
            kafka_epoch: counters.kafka_epoch,
            ever_served_mqtt: policy_rec.ever_served_mqtt,
        }))),
        BrokerQuery::GetRegistration { broker_id } => {
            let rec = load_node_tx(tx, *broker_id, false).await?;
            Ok(Ok(BrokerResult::Registration(rec)))
        }
        BrokerQuery::LookupBoot { boot_id } => {
            let boot: Option<(i32, u64)> = sqlx::query_as(
                "SELECT broker_id, incarnation_id FROM pm_broker_boot WHERE boot_id = ?",
            )
            .bind(boot_id.as_bytes().as_slice())
            .fetch_optional(&mut **tx)
            .await?;
            let Some((broker_id, inc)) = boot else {
                return Ok(Ok(BrokerResult::BootStatus(BootStatus::Absent)));
            };
            let Some(node) = load_node_tx(tx, broker_id, false).await? else {
                return Ok(Ok(BrokerResult::BootStatus(BootStatus::Absent)));
            };
            let status = if node.peer.incarnation_id == inc
                && node.state == BrokerNodeState::Alive
                && !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
            {
                BootStatus::Active(node)
            } else {
                BootStatus::Replaced {
                    peer: Peer {
                        broker_id,
                        incarnation_id: inc,
                    },
                    current_incarnation_id: node.peer.incarnation_id,
                }
            };
            Ok(Ok(BrokerResult::BootStatus(status)))
        }
        BrokerQuery::ListLive { cursor } => {
            let after_id: i32 = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_LIVE_PEERS
                        || c.read_version != counters.membership_epoch
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let Ok(arr): std::result::Result<[u8; 4], _> =
                        c.exclusive_last_key.as_ref().try_into()
                    else {
                        return Ok(Err(BrokerError::StaleCursor));
                    };
                    i32::from_be_bytes(arr)
                }
                None => 0,
            };
            let cutoff = now_ms.saturating_sub(
                policy_rec
                    .policy
                    .broker_ttl_ms
                    .saturating_add(policy_rec.policy.max_clock_error_ms.saturating_mul(2)),
            );
            let rows = sqlx::query(
                "SELECT broker_id, incarnation_id, boot_id, host, kafka_port, mqtt_port, mesh_port,
                        ps_endpoint, sqs_enabled, rack, state, last_renewal_ms, renewal_seq,
                        last_kafka_join_epoch
                 FROM pm_broker_node
                 WHERE state = ? AND last_renewal_ms >= ? AND broker_id > ?
                 ORDER BY broker_id ASC
                 LIMIT ?",
            )
            .bind(BrokerNodeState::Alive as u8)
            .bind(cutoff)
            .bind(after_id)
            .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
            .fetch_all(&mut **tx)
            .await?;

            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut peers = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for row in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                peers.push(decode_node_row(row)?);
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_LIVE_PEERS,
                read_version: counters.membership_epoch,
                exclusive_last_key: peers
                    .last()
                    .unwrap()
                    .peer
                    .broker_id
                    .to_be_bytes()
                    .to_vec()
                    .into(),
            });
            Ok(Ok(BrokerResult::LivePeers(LivePeersPage {
                membership_epoch: counters.membership_epoch,
                kafka_epoch: counters.kafka_epoch,
                eval_time_ms: now_ms,
                ever_served_mqtt: policy_rec.ever_served_mqtt,
                peers,
                next,
            })))
        }
        BrokerQuery::CheckRegistration { peer } => {
            let Some(node) = load_node_tx(tx, peer.broker_id, false).await? else {
                return Ok(Ok(BrokerResult::RegistrationStatus(
                    RegistrationStatus::Absent,
                )));
            };
            let died_at_ms: Option<u64> = sqlx::query_scalar(
                "SELECT died_at_ms FROM pm_broker_incarnation_death
                 WHERE broker_id = ? AND incarnation_id = ?",
            )
            .bind(peer.broker_id)
            .bind(peer.incarnation_id)
            .fetch_optional(&mut **tx)
            .await?;

            let status = if node.peer == *peer {
                if node.state == BrokerNodeState::Alive
                    && !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
                {
                    RegistrationStatus::Live {
                        last_renewal_ms: node.last_renewal_ms,
                        membership_epoch: counters.membership_epoch,
                        kafka_epoch: counters.kafka_epoch,
                    }
                } else if let Some(d) = died_at_ms {
                    RegistrationStatus::Dead { died_at_ms: d }
                } else {
                    RegistrationStatus::Absent
                }
            } else {
                RegistrationStatus::Replaced {
                    current_incarnation_id: node.peer.incarnation_id,
                    died_at_ms,
                }
            };
            Ok(Ok(BrokerResult::RegistrationStatus(status)))
        }
        BrokerQuery::ClusterNow => Ok(Ok(BrokerResult::ClusterNow { now_ms })),
        BrokerQuery::DeathAndNow { target } => {
            let died_at_ms: Option<u64> = sqlx::query_scalar(
                "SELECT died_at_ms FROM pm_broker_incarnation_death
                 WHERE broker_id = ? AND incarnation_id = ?",
            )
            .bind(target.broker_id)
            .bind(target.incarnation_id)
            .fetch_optional(&mut **tx)
            .await?;
            let effective_now = died_at_ms.map_or(now_ms, |d| now_ms.max(d));
            Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                died_at_ms,
                now_ms: effective_now,
            })))
        }
        BrokerQuery::ListDeathCandidates { after, limit } => {
            let cutoff = now_ms.saturating_sub(DEATH_GC_MIN_AGE_MS);
            let max_items = (*limit as usize).min(256);
            let rows: Vec<(i32, u64, u64)> = match after {
                Some(c) => {
                    sqlx::query_as(
                        "SELECT broker_id, incarnation_id, died_at_ms
                         FROM pm_broker_incarnation_death
                         WHERE died_at_ms < ?
                           AND (died_at_ms > ?
                             OR (died_at_ms = ? AND broker_id > ?)
                             OR (died_at_ms = ? AND broker_id = ? AND incarnation_id > ?))
                         ORDER BY died_at_ms ASC, broker_id ASC, incarnation_id ASC
                         LIMIT ?",
                    )
                    .bind(cutoff)
                    .bind(c.died_at_ms)
                    .bind(c.died_at_ms)
                    .bind(c.broker_id)
                    .bind(c.died_at_ms)
                    .bind(c.broker_id)
                    .bind(c.incarnation_id)
                    .bind((max_items + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
                None => {
                    sqlx::query_as(
                        "SELECT broker_id, incarnation_id, died_at_ms
                         FROM pm_broker_incarnation_death
                         WHERE died_at_ms < ?
                         ORDER BY died_at_ms ASC, broker_id ASC, incarnation_id ASC
                         LIMIT ?",
                    )
                    .bind(cutoff)
                    .bind((max_items + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
            };
            let has_more = rows.len() > max_items;
            let candidates: Vec<DeathCandidate> = rows
                .into_iter()
                .take(max_items)
                .map(|(broker_id, incarnation_id, died_at_ms)| DeathCandidate {
                    broker_id,
                    incarnation_id,
                    died_at_ms,
                })
                .collect();
            let next = has_more.then(|| {
                let last = candidates.last().unwrap();
                let mut key = Vec::with_capacity(20);
                key.extend_from_slice(&last.died_at_ms.to_be_bytes());
                key.extend_from_slice(&last.broker_id.to_be_bytes());
                key.extend_from_slice(&last.incarnation_id.to_be_bytes());
                BrokerCursor {
                    scope: CURSOR_SCOPE_DEATH_CANDIDATES,
                    read_version: 0,
                    exclusive_last_key: key.into(),
                }
            });
            Ok(Ok(BrokerResult::DeathCandidates(DeathCandidatesPage {
                now_ms,
                candidates,
                next,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported registry query".into(),
        })),
    }
}

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    policy_rec: &mut BrokerPolicyRecord,
    counters: &mut BrokerCounters,
    req: &BrokerMutateRequest,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match &req.op {
        BrokerMutation::Register {
            requested_id,
            observed_peer,
            incarnation_id,
            advertisement,
        } => {
            let BrokerCaller::Boot(boot_id) = req.caller else {
                return Ok(Err(BrokerError::Invalid {
                    message: "Register requires Boot caller".into(),
                }));
            };
            let existing_boot: Option<i32> = sqlx::query_scalar(
                "SELECT broker_id FROM pm_broker_boot WHERE boot_id = ? FOR UPDATE",
            )
            .bind(boot_id.as_bytes().as_slice())
            .fetch_optional(&mut **tx)
            .await?;
            if existing_boot.is_some() {
                return Ok(Err(BrokerError::Exists));
            }

            let broker_id = match requested_id {
                Some(id) => *id,
                None => {
                    let id = counters.next_broker_id;
                    let Some(next) = id.checked_add(1) else {
                        return Ok(Err(BrokerError::Capacity {
                            message: "broker_id counter exhausted".into(),
                        }));
                    };
                    counters.next_broker_id = next;
                    id
                }
            };

            let existing = load_node_tx(tx, broker_id, true).await?;
            if requested_id.is_some() {
                let actual_prev = existing.as_ref().map(|n| n.peer);
                if actual_prev != *observed_peer {
                    return Ok(Err(BrokerError::Conflict {
                        current_version: counters.membership_epoch,
                    }));
                }
            } else if existing.is_some() {
                return Ok(Err(BrokerError::Conflict {
                    current_version: counters.membership_epoch,
                }));
            }

            if broker_id >= counters.next_broker_id {
                counters.next_broker_id = match broker_id.checked_add(1) {
                    Some(n) => n,
                    None => {
                        return Ok(Err(BrokerError::Capacity {
                            message: "broker_id high-water mark overflow".into(),
                        }));
                    }
                };
            }

            let mut prev_kafka_join_epoch = 0u64;
            let mut prev_was_live_kafka = false;
            if let Some(prev) = existing {
                prev_kafka_join_epoch = prev.last_kafka_join_epoch;
                prev_was_live_kafka =
                    prev.state == BrokerNodeState::Alive && prev.advertisement.kafka_port != 0;
                let cleanup_state = if prev.advertisement.mqtt_port != 0 {
                    RouteCleanupState::Pending
                } else {
                    RouteCleanupState::NotApplicable
                };
                sqlx::query(
                    "INSERT IGNORE INTO pm_broker_incarnation_death
                     (broker_id, incarnation_id, died_at_ms, reason, route_cleanup_state)
                     VALUES (?, ?, ?, ?, ?)",
                )
                .bind(prev.peer.broker_id)
                .bind(prev.peer.incarnation_id)
                .bind(now_ms)
                .bind(DeathReason::Replaced as u8)
                .bind(cleanup_state as u8)
                .execute(&mut **tx)
                .await?;
            }

            let Some(next_mem_epoch) = counters.membership_epoch.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "membership_epoch exhausted".into(),
                }));
            };
            counters.membership_epoch = next_mem_epoch;

            let is_kafka = advertisement.kafka_port != 0;
            let mut new_kafka_join_epoch = prev_kafka_join_epoch;
            if is_kafka || prev_was_live_kafka {
                let Some(next_kafka_epoch) = counters.kafka_epoch.checked_add(1) else {
                    return Ok(Err(BrokerError::Capacity {
                        message: "kafka_epoch exhausted".into(),
                    }));
                };
                counters.kafka_epoch = next_kafka_epoch;
                if is_kafka {
                    new_kafka_join_epoch = next_kafka_epoch;
                }
            }

            if advertisement.mqtt_port != 0 && !policy_rec.ever_served_mqtt {
                policy_rec.ever_served_mqtt = true;
                sqlx::query("UPDATE pm_broker_policy SET ever_served_mqtt = 1 WHERE singleton = 1")
                    .execute(&mut **tx)
                    .await?;
            }

            sqlx::query(
                "INSERT INTO pm_broker_node
                 (broker_id, incarnation_id, boot_id, host, kafka_port, mqtt_port, mesh_port,
                  ps_endpoint, sqs_enabled, rack, state, last_renewal_ms, renewal_seq, last_kafka_join_epoch)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                 ON DUPLICATE KEY UPDATE
                  incarnation_id = VALUES(incarnation_id),
                  boot_id = VALUES(boot_id),
                  host = VALUES(host),
                  kafka_port = VALUES(kafka_port),
                  mqtt_port = VALUES(mqtt_port),
                  mesh_port = VALUES(mesh_port),
                  ps_endpoint = VALUES(ps_endpoint),
                  sqs_enabled = VALUES(sqs_enabled),
                  rack = VALUES(rack),
                  state = VALUES(state),
                  last_renewal_ms = VALUES(last_renewal_ms),
                  renewal_seq = 0,
                  last_kafka_join_epoch = VALUES(last_kafka_join_epoch)",
            )
            .bind(broker_id)
            .bind(*incarnation_id)
            .bind(boot_id.as_bytes().as_slice())
            .bind(advertisement.host.as_bytes())
            .bind(advertisement.kafka_port)
            .bind(advertisement.mqtt_port)
            .bind(advertisement.mesh_port)
            .bind(advertisement.ps_endpoint.as_bytes())
            .bind(u8::from(advertisement.sqs_enabled))
            .bind(advertisement.rack.as_bytes())
            .bind(BrokerNodeState::Alive as u8)
            .bind(now_ms)
            .bind(new_kafka_join_epoch)
            .execute(&mut **tx)
            .await?;

            sqlx::query(
                "INSERT INTO pm_broker_boot (boot_id, broker_id, incarnation_id) VALUES (?, ?, ?)",
            )
            .bind(boot_id.as_bytes().as_slice())
            .bind(broker_id)
            .bind(*incarnation_id)
            .execute(&mut **tx)
            .await?;

            Ok(Ok(BrokerResult::Register(RegisterOutcome {
                peer: Peer {
                    broker_id,
                    incarnation_id: *incarnation_id,
                },
                membership_epoch: counters.membership_epoch,
                kafka_epoch: counters.kafka_epoch,
                broker_ttl_ms: policy_rec.policy.broker_ttl_ms,
                committed_at_ms: now_ms,
            })))
        }
        BrokerMutation::Renew { seq } => {
            let BrokerCaller::Registered(peer) = req.caller else {
                return Ok(Err(BrokerError::Fenced));
            };
            let Some(node) = load_node_tx(tx, peer.broker_id, true).await? else {
                return Ok(Err(BrokerError::Fenced));
            };
            if node.peer != peer
                || node.state != BrokerNodeState::Alive
                || is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
            {
                return Ok(Err(BrokerError::Fenced));
            }
            if *seq < node.renewal_seq {
                return Ok(Err(BrokerError::Conflict {
                    current_version: node.renewal_seq,
                }));
            }
            if *seq == node.renewal_seq {
                return Ok(Ok(BrokerResult::Renew(RenewOutcome {
                    renewal_seq: node.renewal_seq,
                    committed_at_ms: node.last_renewal_ms,
                    membership_epoch: counters.membership_epoch,
                    kafka_epoch: counters.kafka_epoch,
                })));
            }
            sqlx::query(
                "UPDATE pm_broker_node SET last_renewal_ms = ?, renewal_seq = ? WHERE broker_id = ?",
            )
            .bind(now_ms)
            .bind(*seq)
            .bind(peer.broker_id)
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::Renew(RenewOutcome {
                renewal_seq: *seq,
                committed_at_ms: now_ms,
                membership_epoch: counters.membership_epoch,
                kafka_epoch: counters.kafka_epoch,
            })))
        }
        BrokerMutation::Stop => {
            let BrokerCaller::Registered(peer) = req.caller else {
                return Ok(Err(BrokerError::Fenced));
            };
            let Some(node) = load_node_tx(tx, peer.broker_id, true).await? else {
                return Ok(Err(BrokerError::Fenced));
            };
            if node.peer != peer {
                return Ok(Err(BrokerError::Fenced));
            }
            let cleanup_state = if node.advertisement.mqtt_port != 0 {
                RouteCleanupState::Pending
            } else {
                RouteCleanupState::NotApplicable
            };
            sqlx::query(
                "INSERT IGNORE INTO pm_broker_incarnation_death
                 (broker_id, incarnation_id, died_at_ms, reason, route_cleanup_state)
                 VALUES (?, ?, ?, ?, ?)",
            )
            .bind(peer.broker_id)
            .bind(peer.incarnation_id)
            .bind(now_ms)
            .bind(DeathReason::Stopped as u8)
            .bind(cleanup_state as u8)
            .execute(&mut **tx)
            .await?;
            let died_at: u64 = sqlx::query_scalar(
                "SELECT died_at_ms FROM pm_broker_incarnation_death
                 WHERE broker_id = ? AND incarnation_id = ?",
            )
            .bind(peer.broker_id)
            .bind(peer.incarnation_id)
            .fetch_one(&mut **tx)
            .await?;
            if node.state == BrokerNodeState::Alive {
                sqlx::query("UPDATE pm_broker_node SET state = ? WHERE broker_id = ?")
                    .bind(BrokerNodeState::Dead as u8)
                    .bind(peer.broker_id)
                    .execute(&mut **tx)
                    .await?;
                counters.membership_epoch = counters.membership_epoch.saturating_add(1);
                if node.advertisement.kafka_port != 0 {
                    counters.kafka_epoch = counters.kafka_epoch.saturating_add(1);
                }
            }
            Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                died_at_ms: Some(died_at),
                now_ms: now_ms.max(died_at),
            })))
        }
        BrokerMutation::ConfirmExpired { target } => {
            let existing_death: Option<u64> = sqlx::query_scalar(
                "SELECT died_at_ms FROM pm_broker_incarnation_death
                 WHERE broker_id = ? AND incarnation_id = ? FOR SHARE",
            )
            .bind(target.broker_id)
            .bind(target.incarnation_id)
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(d) = existing_death {
                return Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                    died_at_ms: Some(d),
                    now_ms: now_ms.max(d),
                })));
            }
            let mut cleanup_state = RouteCleanupState::NotApplicable;
            if let Some(node) = load_node_tx(tx, target.broker_id, true).await?
                && node.peer == *target
            {
                if node.state == BrokerNodeState::Alive
                    && !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
                {
                    return Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                        died_at_ms: None,
                        now_ms,
                    })));
                }
                if node.advertisement.mqtt_port != 0 {
                    cleanup_state = RouteCleanupState::Pending;
                }
                if node.state == BrokerNodeState::Alive {
                    sqlx::query("UPDATE pm_broker_node SET state = ? WHERE broker_id = ?")
                        .bind(BrokerNodeState::Dead as u8)
                        .bind(target.broker_id)
                        .execute(&mut **tx)
                        .await?;
                    counters.membership_epoch = counters.membership_epoch.saturating_add(1);
                    if node.advertisement.kafka_port != 0 {
                        counters.kafka_epoch = counters.kafka_epoch.saturating_add(1);
                    }
                }
            }
            sqlx::query(
                "INSERT IGNORE INTO pm_broker_incarnation_death
                 (broker_id, incarnation_id, died_at_ms, reason, route_cleanup_state)
                 VALUES (?, ?, ?, ?, ?)",
            )
            .bind(target.broker_id)
            .bind(target.incarnation_id)
            .bind(now_ms)
            .bind(DeathReason::Expired as u8)
            .bind(cleanup_state as u8)
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                died_at_ms: Some(now_ms),
                now_ms,
            })))
        }
        BrokerMutation::CollectDeaths { candidates } => {
            let cutoff = now_ms.saturating_sub(DEATH_GC_MIN_AGE_MS);
            let mut deleted = 0u32;
            for cand in candidates {
                if cand.died_at_ms >= cutoff {
                    continue;
                }
                if let Some(node) = load_node_tx(tx, cand.broker_id, false).await?
                    && node.peer.incarnation_id == cand.incarnation_id
                    && node.state == BrokerNodeState::Alive
                {
                    continue;
                }
                let res = sqlx::query(
                    "DELETE FROM pm_broker_incarnation_death
                     WHERE broker_id = ? AND incarnation_id = ? AND died_at_ms = ?
                       AND died_at_ms < ? AND route_cleanup_state != ?",
                )
                .bind(cand.broker_id)
                .bind(cand.incarnation_id)
                .bind(cand.died_at_ms)
                .bind(cutoff)
                .bind(RouteCleanupState::Pending as u8)
                .execute(&mut **tx)
                .await?;
                deleted += res.rows_affected() as u32;
            }
            Ok(Ok(BrokerResult::CollectDeaths(CollectDeathsResult {
                deleted,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported registry mutation".into(),
        })),
    }
}

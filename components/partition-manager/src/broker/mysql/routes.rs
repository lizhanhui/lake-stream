//! MySQL executor for incarnation-scoped MQTT subscription route checkpoints.

use partition_api::broker::{
    ApplyRouteDeltaResult, BrokerCaller, BrokerError, BrokerMutateRequest, BrokerMutation,
    BrokerQuery, BrokerResult, DropRoutesResult, MAX_BROKER_PAGE_ROWS, ReadRoutesPage,
    SharedRouteEntry,
};
use sqlx::{MySql, Row, Transaction};

use crate::Result;

const CURSOR_SCOPE_READ_ROUTES: u8 = 40;

pub(super) async fn has_remaining_routes_tx(
    tx: &mut Transaction<'_, MySql>,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<bool> {
    let sub: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM pm_broker_sub_route WHERE broker_id = ? AND incarnation_id = ? LIMIT 1",
    )
    .bind(broker_id)
    .bind(incarnation_id)
    .fetch_optional(&mut **tx)
    .await?;
    if sub.is_some() {
        return Ok(true);
    }
    let shared: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM pm_broker_shared_sub_route WHERE broker_id = ? AND incarnation_id = ? LIMIT 1",
    )
    .bind(broker_id)
    .bind(incarnation_id)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(shared.is_some())
}

pub(super) async fn execute_query(
    tx: &mut Transaction<'_, MySql>,
    query: &BrokerQuery,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let BrokerQuery::ReadRoutes { peer, cursor } = query else {
        return Ok(Err(BrokerError::Invalid {
            message: "unsupported route query".into(),
        }));
    };
    let route_version: u64 = sqlx::query_scalar(
        "SELECT route_version FROM pm_broker_route_head WHERE broker_id = ? AND incarnation_id = ?",
    )
    .bind(peer.broker_id)
    .bind(peer.incarnation_id)
    .fetch_optional(&mut **tx)
    .await?
    .unwrap_or(0);

    if let Some(c) = cursor
        && (c.scope != CURSOR_SCOPE_READ_ROUTES || c.read_version != route_version)
    {
        return Ok(Err(BrokerError::StaleCursor));
    }

    let ord_rows = sqlx::query(
        "SELECT topic_filter FROM pm_broker_sub_route
         WHERE broker_id = ? AND incarnation_id = ?
         ORDER BY topic_filter ASC LIMIT ?",
    )
    .bind(peer.broker_id)
    .bind(peer.incarnation_id)
    .bind(MAX_BROKER_PAGE_ROWS as i64)
    .fetch_all(&mut **tx)
    .await?;

    let mut ordinary = Vec::with_capacity(ord_rows.len());
    for r in ord_rows {
        let bytes: Vec<u8> = r.get("topic_filter");
        if let Ok(s) = String::from_utf8(bytes) {
            ordinary.push(s);
        }
    }

    let remaining = MAX_BROKER_PAGE_ROWS.saturating_sub(ordinary.len());
    let mut shared = Vec::new();
    if remaining > 0 {
        let shared_rows = sqlx::query(
            "SELECT share_group, topic_filter, local_members FROM pm_broker_shared_sub_route
             WHERE broker_id = ? AND incarnation_id = ?
             ORDER BY share_group ASC, topic_filter ASC LIMIT ?",
        )
        .bind(peer.broker_id)
        .bind(peer.incarnation_id)
        .bind(remaining as i64)
        .fetch_all(&mut **tx)
        .await?;
        for r in shared_rows {
            let g_b: Vec<u8> = r.get("share_group");
            let f_b: Vec<u8> = r.get("topic_filter");
            let local_members: u32 = r.get("local_members");
            if local_members > 0
                && let (Ok(share_group), Ok(filter)) =
                    (String::from_utf8(g_b), String::from_utf8(f_b))
            {
                shared.push(SharedRouteEntry {
                    share_group,
                    filter,
                    local_members,
                });
            }
        }
    }

    Ok(Ok(BrokerResult::ReadRoutes(ReadRoutesPage {
        route_version,
        ordinary,
        shared,
        next: None,
    })))
}

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    req: &BrokerMutateRequest,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let BrokerCaller::Registered(caller_peer) = req.caller else {
        return Ok(Err(BrokerError::Fenced));
    };

    match &req.op {
        BrokerMutation::ApplyRouteDelta {
            base_route_version,
            ordinary,
            shared,
        } => {
            sqlx::query(
                "INSERT IGNORE INTO pm_broker_route_head (broker_id, incarnation_id, route_version)
                 VALUES (?, ?, 0)",
            )
            .bind(caller_peer.broker_id)
            .bind(caller_peer.incarnation_id)
            .execute(&mut **tx)
            .await?;

            let cur_version: u64 = sqlx::query_scalar(
                "SELECT route_version FROM pm_broker_route_head
                 WHERE broker_id = ? AND incarnation_id = ? FOR UPDATE",
            )
            .bind(caller_peer.broker_id)
            .bind(caller_peer.incarnation_id)
            .fetch_one(&mut **tx)
            .await?;

            if cur_version != *base_route_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: cur_version,
                }));
            }

            for item in ordinary {
                if item.present {
                    sqlx::query(
                        "INSERT IGNORE INTO pm_broker_sub_route
                         (broker_id, incarnation_id, topic_filter) VALUES (?, ?, ?)",
                    )
                    .bind(caller_peer.broker_id)
                    .bind(caller_peer.incarnation_id)
                    .bind(item.filter.as_bytes())
                    .execute(&mut **tx)
                    .await?;
                } else {
                    sqlx::query(
                        "DELETE FROM pm_broker_sub_route
                         WHERE broker_id = ? AND incarnation_id = ? AND topic_filter = ?",
                    )
                    .bind(caller_peer.broker_id)
                    .bind(caller_peer.incarnation_id)
                    .bind(item.filter.as_bytes())
                    .execute(&mut **tx)
                    .await?;
                }
            }

            for item in shared {
                if item.local_members == 0 {
                    sqlx::query(
                        "DELETE FROM pm_broker_shared_sub_route
                         WHERE broker_id = ? AND incarnation_id = ?
                           AND share_group = ? AND topic_filter = ?",
                    )
                    .bind(caller_peer.broker_id)
                    .bind(caller_peer.incarnation_id)
                    .bind(item.share_group.as_bytes())
                    .bind(item.filter.as_bytes())
                    .execute(&mut **tx)
                    .await?;
                } else {
                    sqlx::query(
                        "INSERT INTO pm_broker_shared_sub_route
                         (broker_id, incarnation_id, share_group, topic_filter, local_members)
                         VALUES (?, ?, ?, ?, ?)
                         ON DUPLICATE KEY UPDATE local_members = VALUES(local_members)",
                    )
                    .bind(caller_peer.broker_id)
                    .bind(caller_peer.incarnation_id)
                    .bind(item.share_group.as_bytes())
                    .bind(item.filter.as_bytes())
                    .bind(item.local_members)
                    .execute(&mut **tx)
                    .await?;
                }
            }

            let Some(next_version) = cur_version.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "route_version exhausted".into(),
                }));
            };
            sqlx::query(
                "UPDATE pm_broker_route_head SET route_version = ?
                 WHERE broker_id = ? AND incarnation_id = ?",
            )
            .bind(next_version)
            .bind(caller_peer.broker_id)
            .bind(caller_peer.incarnation_id)
            .execute(&mut **tx)
            .await?;

            Ok(Ok(BrokerResult::ApplyRouteDelta(ApplyRouteDeltaResult {
                route_version: next_version,
            })))
        }
        BrokerMutation::DropRoutes { dead_peer, .. } => {
            let dead: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM pm_broker_incarnation_death
                 WHERE broker_id = ? AND incarnation_id = ? FOR SHARE",
            )
            .bind(dead_peer.broker_id)
            .bind(dead_peer.incarnation_id)
            .fetch_optional(&mut **tx)
            .await?;
            if dead.is_none() {
                return Ok(Err(BrokerError::Conflict { current_version: 0 }));
            }

            let sub_res = sqlx::query(
                "DELETE FROM pm_broker_sub_route
                 WHERE broker_id = ? AND incarnation_id = ? LIMIT ?",
            )
            .bind(dead_peer.broker_id)
            .bind(dead_peer.incarnation_id)
            .bind(MAX_BROKER_PAGE_ROWS as i64)
            .execute(&mut **tx)
            .await?;
            let mut deleted = sub_res.rows_affected() as u32;

            let shared_res = sqlx::query(
                "DELETE FROM pm_broker_shared_sub_route
                 WHERE broker_id = ? AND incarnation_id = ? LIMIT ?",
            )
            .bind(dead_peer.broker_id)
            .bind(dead_peer.incarnation_id)
            .bind(MAX_BROKER_PAGE_ROWS as i64)
            .execute(&mut **tx)
            .await?;
            deleted += shared_res.rows_affected() as u32;

            let remaining =
                has_remaining_routes_tx(tx, dead_peer.broker_id, dead_peer.incarnation_id).await?;
            if !remaining {
                sqlx::query(
                    "DELETE FROM pm_broker_route_head WHERE broker_id = ? AND incarnation_id = ?",
                )
                .bind(dead_peer.broker_id)
                .bind(dead_peer.incarnation_id)
                .execute(&mut **tx)
                .await?;
            }
            Ok(Ok(BrokerResult::DropRoutes(DropRoutesResult {
                deleted,
                done: !remaining,
                next: None,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported route mutation".into(),
        })),
    }
}

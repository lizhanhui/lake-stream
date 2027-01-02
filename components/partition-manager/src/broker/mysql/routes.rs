//! MySQL executor for PM route-cleanup tracking (`ListPendingRouteCleanups`,
//! `RecordRoutesCleared`) for confirmed-dead MQTT broker incarnations.

use partition_api::broker::{
    BrokerCursor, BrokerError, BrokerMutateRequest, BrokerMutation, BrokerQuery, BrokerResult,
    MAX_BROKER_PAGE_ROWS, Peer, PendingRouteCleanup, PendingRouteCleanupsPage, RouteCleanupState,
};
use sqlx::{MySql, Row, Transaction};

use crate::Result;

const CURSOR_SCOPE_PENDING_ROUTE_CLEANUPS: u8 = 41;

pub(super) async fn execute_query(
    tx: &mut Transaction<'_, MySql>,
    query: &BrokerQuery,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let BrokerQuery::ListPendingRouteCleanups { cursor } = query else {
        return Ok(Err(BrokerError::Invalid {
            message: "unsupported route cleanup query".into(),
        }));
    };
    let (after_bid, after_inc): (Option<i32>, Option<u64>) = match cursor {
        Some(c) => {
            if c.scope != CURSOR_SCOPE_PENDING_ROUTE_CLEANUPS || c.exclusive_last_key.len() != 12 {
                return Ok(Err(BrokerError::StaleCursor));
            }
            let bid = i32::from_be_bytes(c.exclusive_last_key[0..4].try_into().unwrap());
            let inc = u64::from_be_bytes(c.exclusive_last_key[4..12].try_into().unwrap());
            (Some(bid), Some(inc))
        }
        None => (None, None),
    };

    let rows = if let (Some(bid), Some(inc)) = (after_bid, after_inc) {
        sqlx::query(
            "SELECT broker_id, incarnation_id, died_at_ms
             FROM pm_broker_incarnation_death
             WHERE route_cleanup_state = ?
               AND (broker_id > ? OR (broker_id = ? AND incarnation_id > ?))
             ORDER BY broker_id ASC, incarnation_id ASC
             LIMIT ?",
        )
        .bind(RouteCleanupState::Pending as u8)
        .bind(bid)
        .bind(bid)
        .bind(inc)
        .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
        .fetch_all(&mut **tx)
        .await?
    } else {
        sqlx::query(
            "SELECT broker_id, incarnation_id, died_at_ms
             FROM pm_broker_incarnation_death
             WHERE route_cleanup_state = ?
             ORDER BY broker_id ASC, incarnation_id ASC
             LIMIT ?",
        )
        .bind(RouteCleanupState::Pending as u8)
        .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
        .fetch_all(&mut **tx)
        .await?
    };

    let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
    let mut entries = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
    for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
        entries.push(PendingRouteCleanup {
            peer: Peer {
                broker_id: r.get("broker_id"),
                incarnation_id: r.get("incarnation_id"),
            },
            died_at_ms: r.get("died_at_ms"),
        });
    }
    let next = has_more.then(|| {
        let last = entries.last().unwrap();
        let mut key = Vec::with_capacity(12);
        key.extend_from_slice(&last.peer.broker_id.to_be_bytes());
        key.extend_from_slice(&last.peer.incarnation_id.to_be_bytes());
        BrokerCursor {
            scope: CURSOR_SCOPE_PENDING_ROUTE_CLEANUPS,
            read_version: 0,
            exclusive_last_key: key.into(),
        }
    });
    Ok(Ok(BrokerResult::PendingRouteCleanups(
        PendingRouteCleanupsPage { entries, next },
    )))
}

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    req: &BrokerMutateRequest,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let BrokerMutation::RecordRoutesCleared { target, died_at_ms } = &req.op else {
        return Ok(Err(BrokerError::Invalid {
            message: "unsupported route cleanup mutation".into(),
        }));
    };
    let existing: Option<(u64, u8)> = sqlx::query_as(
        "SELECT died_at_ms, route_cleanup_state
         FROM pm_broker_incarnation_death
         WHERE broker_id = ? AND incarnation_id = ? FOR UPDATE",
    )
    .bind(target.broker_id)
    .bind(target.incarnation_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((stored_died_at, state_raw)) = existing else {
        return Ok(Err(BrokerError::NotFound));
    };
    if stored_died_at != *died_at_ms {
        return Ok(Err(BrokerError::Conflict {
            current_version: stored_died_at,
        }));
    }
    if state_raw == RouteCleanupState::Pending as u8 {
        sqlx::query(
            "UPDATE pm_broker_incarnation_death
             SET route_cleanup_state = ?
             WHERE broker_id = ? AND incarnation_id = ?",
        )
        .bind(RouteCleanupState::Done as u8)
        .bind(target.broker_id)
        .bind(target.incarnation_id)
        .execute(&mut **tx)
        .await?;
    }
    Ok(Ok(BrokerResult::Ack))
}

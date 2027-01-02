//! RocksDB executor for PM route-cleanup tracking (`ListPendingRouteCleanups`,
//! `RecordRoutesCleared`) for confirmed-dead MQTT broker incarnations.

use std::io;

use partition_api::broker::{
    BrokerCursor, BrokerError, BrokerMutateRequest, BrokerMutation, BrokerQuery, BrokerResult,
    MAX_BROKER_PAGE_ROWS, Peer, PendingRouteCleanup, PendingRouteCleanupsPage, RouteCleanupState,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};

use super::{BatchOps, db_get};
use crate::broker::DeathRecord;
use crate::broker::keys::{
    PREFIX_ROUTE_CLEANUP_PENDING, death_key, parse_route_cleanup_pending_key,
    route_cleanup_pending_key,
};

const CURSOR_SCOPE_PENDING_ROUTE_CLEANUPS: u8 = 41;

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    query: &BrokerQuery,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let BrokerQuery::ListPendingRouteCleanups { cursor } = query else {
        return Ok(Err(BrokerError::Invalid {
            message: "unsupported route cleanup query".into(),
        }));
    };
    let start = match cursor {
        Some(c) => {
            if c.scope != CURSOR_SCOPE_PENDING_ROUTE_CLEANUPS {
                return Ok(Err(BrokerError::StaleCursor));
            }
            let mut k = c.exclusive_last_key.to_vec();
            k.push(0);
            k
        }
        None => PREFIX_ROUTE_CLEANUP_PENDING.to_vec(),
    };

    let mut entries = Vec::new();
    let mut last_key = Vec::new();
    let mut has_more = false;
    for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_ROUTE_CLEANUP_PENDING) {
            break;
        }
        if entries.len() >= MAX_BROKER_PAGE_ROWS {
            has_more = true;
            break;
        }
        let Some((broker_id, incarnation_id)) = parse_route_cleanup_pending_key(&k) else {
            continue;
        };
        if v.len() != 8 {
            continue;
        }
        let died_at_ms = u64::from_be_bytes(v[0..8].try_into().unwrap());
        entries.push(PendingRouteCleanup {
            peer: Peer {
                broker_id,
                incarnation_id,
            },
            died_at_ms,
        });
        last_key = k.to_vec();
    }
    let next = has_more.then(|| BrokerCursor {
        scope: CURSOR_SCOPE_PENDING_ROUTE_CLEANUPS,
        read_version: 0,
        exclusive_last_key: last_key.into(),
    });
    Ok(Ok(BrokerResult::PendingRouteCleanups(
        PendingRouteCleanupsPage { entries, next },
    )))
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    req: &BrokerMutateRequest,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let BrokerMutation::RecordRoutesCleared { target, died_at_ms } = &req.op else {
        return Ok(Err(BrokerError::Invalid {
            message: "unsupported route cleanup mutation".into(),
        }));
    };
    let dk = death_key(target.broker_id, target.incarnation_id);
    let Some(mut death) = db_get::<DeathRecord>(db, &dk)? else {
        return Ok(Err(BrokerError::NotFound));
    };
    if death.died_at_ms != *died_at_ms {
        return Ok(Err(BrokerError::Conflict {
            current_version: death.died_at_ms,
        }));
    }
    if death.route_cleanup_state == RouteCleanupState::Pending {
        death.route_cleanup_state = RouteCleanupState::Done;
        ops.put(dk, &death)?;
        ops.delete(route_cleanup_pending_key(
            target.broker_id,
            target.incarnation_id,
        ));
    }
    Ok(Ok(BrokerResult::Ack))
}

//! RocksDB executor for incarnation-scoped MQTT subscription route checkpoints.

use std::io;

use partition_api::broker::{
    ApplyRouteDeltaResult, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerQuery, BrokerResult, DropRoutesResult, MAX_BROKER_PAGE_ROWS,
    ReadRoutesPage, SharedRouteEntry,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};

use super::{BatchOps, db_get, snap_get};
use crate::broker::DeathRecord;
use crate::broker::keys::{
    death_key, parse_shared_sub_route_suffix, route_head_key, shared_sub_route_key,
    shared_sub_route_peer_prefix, sub_route_key, sub_route_peer_prefix,
};

const CURSOR_SCOPE_READ_ROUTES: u8 = 40;

pub(super) fn has_remaining_routes(
    db: &DB,
    broker_id: i32,
    incarnation_id: u64,
) -> io::Result<bool> {
    let sub_prefix = sub_route_peer_prefix(broker_id, incarnation_id);
    if let Some(item) = db
        .iterator(IteratorMode::From(&sub_prefix, Direction::Forward))
        .next()
    {
        let (k, _) = item.map_err(io::Error::other)?;
        if k.starts_with(&sub_prefix) {
            return Ok(true);
        }
    }
    let shared_prefix = shared_sub_route_peer_prefix(broker_id, incarnation_id);
    if let Some(item) = db
        .iterator(IteratorMode::From(&shared_prefix, Direction::Forward))
        .next()
    {
        let (k, _) = item.map_err(io::Error::other)?;
        if k.starts_with(&shared_prefix) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    query: &BrokerQuery,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let BrokerQuery::ReadRoutes { peer, cursor } = query else {
        return Ok(Err(BrokerError::Invalid {
            message: "unsupported route query".into(),
        }));
    };
    let route_version =
        snap_get::<u64>(snap, &route_head_key(peer.broker_id, peer.incarnation_id))?.unwrap_or(0);

    // Cursor layout: [phase: u8 (0 = ordinary, 1 = shared)][last_key_bytes...]
    let (start_phase, after_key): (u8, Vec<u8>) = match cursor {
        Some(c) => {
            if c.scope != CURSOR_SCOPE_READ_ROUTES
                || c.read_version != route_version
                || c.exclusive_last_key.is_empty()
            {
                return Ok(Err(BrokerError::StaleCursor));
            }
            (c.exclusive_last_key[0], c.exclusive_last_key[1..].to_vec())
        }
        None => (0, Vec::new()),
    };

    let mut ordinary = Vec::new();
    let mut shared = Vec::new();
    let mut last_cursor_key = Vec::new();
    let mut has_more = false;

    if start_phase == 0 {
        let prefix = sub_route_peer_prefix(peer.broker_id, peer.incarnation_id);
        let start = if after_key.is_empty() {
            prefix.clone()
        } else {
            let mut k = after_key.clone();
            k.push(0);
            k
        };
        for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
            let (k, _) = item.map_err(io::Error::other)?;
            if !k.starts_with(&prefix) {
                break;
            }
            if ordinary.len() >= MAX_BROKER_PAGE_ROWS {
                has_more = true;
                break;
            }
            if let Some(suffix) = k.strip_prefix(prefix.as_slice())
                && let Ok(f) = std::str::from_utf8(suffix)
            {
                ordinary.push(f.to_owned());
                last_cursor_key.clear();
                last_cursor_key.push(0);
                last_cursor_key.extend_from_slice(&k);
            }
        }
    }

    if !has_more {
        let prefix = shared_sub_route_peer_prefix(peer.broker_id, peer.incarnation_id);
        let start = if start_phase == 1 && !after_key.is_empty() {
            let mut k = after_key;
            k.push(0);
            k
        } else {
            prefix.clone()
        };
        for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
            let (k, v) = item.map_err(io::Error::other)?;
            if !k.starts_with(&prefix) {
                break;
            }
            if ordinary.len() + shared.len() >= MAX_BROKER_PAGE_ROWS {
                has_more = true;
                break;
            }
            if let Some(suffix) = k.strip_prefix(prefix.as_slice())
                && let Some((share_group, filter)) = parse_shared_sub_route_suffix(suffix)
            {
                let local_members: u32 = serde_json::from_slice(&v).map_err(io::Error::other)?;
                if local_members > 0 {
                    shared.push(SharedRouteEntry {
                        share_group,
                        filter,
                        local_members,
                    });
                    last_cursor_key.clear();
                    last_cursor_key.push(1);
                    last_cursor_key.extend_from_slice(&k);
                }
            }
        }
    }

    let next = has_more.then(|| BrokerCursor {
        scope: CURSOR_SCOPE_READ_ROUTES,
        read_version: route_version,
        exclusive_last_key: last_cursor_key.into(),
    });
    Ok(Ok(BrokerResult::ReadRoutes(ReadRoutesPage {
        route_version,
        ordinary,
        shared,
        next,
    })))
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    req: &BrokerMutateRequest,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let BrokerCaller::Registered(caller_peer) = req.caller else {
        return Ok(Err(BrokerError::Fenced));
    };

    match &req.op {
        BrokerMutation::ApplyRouteDelta {
            base_route_version,
            ordinary,
            shared,
        } => {
            let rk = route_head_key(caller_peer.broker_id, caller_peer.incarnation_id);
            let cur_version = db_get::<u64>(db, &rk)?.unwrap_or(0);
            if cur_version != *base_route_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: cur_version,
                }));
            }
            for item in ordinary {
                let k = sub_route_key(
                    caller_peer.broker_id,
                    caller_peer.incarnation_id,
                    &item.filter,
                );
                if item.present {
                    ops.put_raw(k, Vec::new());
                } else {
                    ops.delete(k);
                }
            }
            for item in shared {
                let k = shared_sub_route_key(
                    caller_peer.broker_id,
                    caller_peer.incarnation_id,
                    &item.share_group,
                    &item.filter,
                );
                if item.local_members == 0 {
                    ops.delete(k);
                } else {
                    ops.put(k, &item.local_members)?;
                }
            }
            let Some(next_version) = cur_version.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "route_version exhausted".into(),
                }));
            };
            ops.put(rk, &next_version)?;
            Ok(Ok(BrokerResult::ApplyRouteDelta(ApplyRouteDeltaResult {
                route_version: next_version,
            })))
        }
        BrokerMutation::DropRoutes { dead_peer, .. } => {
            // Must require confirmed death before deleting a peer's routes!
            if db_get::<DeathRecord>(
                db,
                &death_key(dead_peer.broker_id, dead_peer.incarnation_id),
            )?
            .is_none()
            {
                return Ok(Err(BrokerError::Conflict { current_version: 0 }));
            }

            let budget = MAX_BROKER_PAGE_ROWS as u32;
            let mut deleted = 0u32;
            let mut more = false;

            let sub_prefix = sub_route_peer_prefix(dead_peer.broker_id, dead_peer.incarnation_id);
            for item in db.iterator(IteratorMode::From(&sub_prefix, Direction::Forward)) {
                let (k, _) = item.map_err(io::Error::other)?;
                if !k.starts_with(&sub_prefix) {
                    break;
                }
                if deleted >= budget {
                    more = true;
                    break;
                }
                ops.delete(k.to_vec());
                deleted += 1;
            }

            let shared_prefix =
                shared_sub_route_peer_prefix(dead_peer.broker_id, dead_peer.incarnation_id);
            for item in db.iterator(IteratorMode::From(&shared_prefix, Direction::Forward)) {
                let (k, _) = item.map_err(io::Error::other)?;
                if !k.starts_with(&shared_prefix) {
                    break;
                }
                if deleted >= budget {
                    more = true;
                    break;
                }
                ops.delete(k.to_vec());
                deleted += 1;
            }

            if !more {
                ops.delete(route_head_key(
                    dead_peer.broker_id,
                    dead_peer.incarnation_id,
                ));
            }
            Ok(Ok(BrokerResult::DropRoutes(DropRoutesResult {
                deleted,
                done: !more,
                next: None,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported route mutation".into(),
        })),
    }
}

//! RocksDB executor for broker registry, clock, liveness, and incarnation-death operations.

use std::io;

use partition_api::broker::{
    BootStatus, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest, BrokerMutation,
    BrokerNodeRecord, BrokerNodeState, BrokerPolicy, BrokerPolicyResult, BrokerQuery, BrokerResult,
    CollectDeathsResult, DEATH_GC_MIN_AGE_MS, DeathAndNowResult, DeathCandidate,
    DeathCandidatesPage, DeathReason, LivePeersPage, MAX_BROKER_PAGE_ROWS, Peer, RegisterOutcome,
    RegistrationStatus, RenewOutcome, RouteCleanupState,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode, WriteBatch};

use super::{BatchOps, batch_put, db_get, snap_get};
use crate::broker::keys::{
    KEY_POLICY, PREFIX_DEATH_TIME, PREFIX_NODE, boot_key, death_key, death_time_key,
    kafka_join_key, node_key, parse_death_time_key, route_cleanup_pending_key,
};
use crate::broker::{
    BootLookupRecord, BrokerCounters, BrokerPolicyRecord, DeathRecord, is_peer_expired,
};

const CURSOR_SCOPE_LIVE_PEERS: u8 = 1;
const CURSOR_SCOPE_DEATH_CANDIDATES: u8 = 2;

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    policy_rec: &BrokerPolicyRecord,
    counters: &BrokerCounters,
    query: &BrokerQuery,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::GetBrokerPolicy => Ok(Ok(BrokerResult::BrokerPolicy(BrokerPolicyResult {
            policy: policy_rec.policy.clone(),
            now_ms,
            membership_epoch: counters.membership_epoch,
            kafka_epoch: counters.kafka_epoch,
            ever_served_mqtt: policy_rec.ever_served_mqtt,
        }))),
        BrokerQuery::GetRegistration { broker_id } => {
            let rec: Option<BrokerNodeRecord> = snap_get(snap, &node_key(*broker_id))?;
            Ok(Ok(BrokerResult::Registration(rec)))
        }
        BrokerQuery::LookupBoot { boot_id } => {
            let Some(boot): Option<BootLookupRecord> = snap_get(snap, &boot_key(*boot_id))? else {
                return Ok(Ok(BrokerResult::BootStatus(BootStatus::Absent)));
            };
            let Some(node): Option<BrokerNodeRecord> = snap_get(snap, &node_key(boot.broker_id))?
            else {
                return Ok(Ok(BrokerResult::BootStatus(BootStatus::Absent)));
            };
            let status = if node.peer.incarnation_id == boot.incarnation_id
                && node.state == BrokerNodeState::Alive
                && !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
            {
                BootStatus::Active(node)
            } else {
                BootStatus::Replaced {
                    peer: Peer {
                        broker_id: boot.broker_id,
                        incarnation_id: boot.incarnation_id,
                    },
                    current_incarnation_id: node.peer.incarnation_id,
                }
            };
            Ok(Ok(BrokerResult::BootStatus(status)))
        }
        BrokerQuery::ListLive { cursor } => {
            let start_key = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_LIVE_PEERS
                        || c.read_version != counters.membership_epoch
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    next_after_key(&c.exclusive_last_key)
                }
                None => PREFIX_NODE.to_vec(),
            };

            let mut peers = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start_key, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_NODE) {
                    break;
                }
                let node: BrokerNodeRecord =
                    serde_json::from_slice(&v).map_err(io::Error::other)?;
                if node.state == BrokerNodeState::Alive
                    && !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
                {
                    if peers.len() >= MAX_BROKER_PAGE_ROWS {
                        has_more = true;
                        break;
                    }
                    last_key = k.to_vec();
                    peers.push(node);
                }
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_LIVE_PEERS,
                read_version: counters.membership_epoch,
                exclusive_last_key: last_key.into(),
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
            let Some(node): Option<BrokerNodeRecord> = snap_get(snap, &node_key(peer.broker_id))?
            else {
                return Ok(Ok(BrokerResult::RegistrationStatus(
                    RegistrationStatus::Absent,
                )));
            };
            let death: Option<DeathRecord> =
                snap_get(snap, &death_key(peer.broker_id, peer.incarnation_id))?;
            let status = if node.peer == *peer {
                if node.state == BrokerNodeState::Alive
                    && !is_peer_expired(node.last_renewal_ms, now_ms, &policy_rec.policy)
                {
                    RegistrationStatus::Live {
                        last_renewal_ms: node.last_renewal_ms,
                        membership_epoch: counters.membership_epoch,
                        kafka_epoch: counters.kafka_epoch,
                    }
                } else if let Some(d) = death {
                    RegistrationStatus::Dead {
                        died_at_ms: d.died_at_ms,
                    }
                } else {
                    RegistrationStatus::Absent
                }
            } else {
                RegistrationStatus::Replaced {
                    current_incarnation_id: node.peer.incarnation_id,
                    died_at_ms: death.map(|d| d.died_at_ms),
                }
            };
            Ok(Ok(BrokerResult::RegistrationStatus(status)))
        }
        BrokerQuery::ClusterNow => Ok(Ok(BrokerResult::ClusterNow { now_ms })),
        BrokerQuery::DeathAndNow { target } => {
            let death: Option<DeathRecord> =
                snap_get(snap, &death_key(target.broker_id, target.incarnation_id))?;
            let died_at_ms = death.map(|d| d.died_at_ms);
            let effective_now = died_at_ms.map_or(now_ms, |d| now_ms.max(d));
            Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                died_at_ms,
                now_ms: effective_now,
            })))
        }
        BrokerQuery::ListDeathCandidates { after, limit } => {
            let cutoff = now_ms.saturating_sub(DEATH_GC_MIN_AGE_MS);
            let start_key = match after {
                Some(c) => {
                    next_after_key(&death_time_key(c.died_at_ms, c.broker_id, c.incarnation_id))
                }
                None => PREFIX_DEATH_TIME.to_vec(),
            };
            let max_items = (*limit as usize).min(256);
            let mut candidates = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start_key, Direction::Forward)) {
                let (k, _) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_DEATH_TIME) {
                    break;
                }
                let Some((died_at_ms, broker_id, incarnation_id)) = parse_death_time_key(&k) else {
                    continue;
                };
                if died_at_ms >= cutoff {
                    break;
                }
                if candidates.len() >= max_items {
                    has_more = true;
                    break;
                }
                last_key = k.to_vec();
                candidates.push(DeathCandidate {
                    broker_id,
                    incarnation_id,
                    died_at_ms,
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_DEATH_CANDIDATES,
                read_version: 0,
                exclusive_last_key: last_key.into(),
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

pub(super) fn settle_due_expiries(
    db: &DB,
    batch: &mut WriteBatch,
    policy: &BrokerPolicy,
    counters: &mut BrokerCounters,
    now_ms: u64,
    max_count: u32,
) -> io::Result<u32> {
    let mut settled = 0u32;
    for item in db.iterator(IteratorMode::From(PREFIX_NODE, Direction::Forward)) {
        if settled >= max_count {
            break;
        }
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_NODE) {
            break;
        }
        let mut node: BrokerNodeRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
        if node.state != BrokerNodeState::Alive
            || !is_peer_expired(node.last_renewal_ms, now_ms, policy)
        {
            continue;
        }
        let was_kafka = node.advertisement.kafka_port != 0;
        node.state = BrokerNodeState::Dead;
        batch_put(batch, &k, &node)?;

        let dk = death_key(node.peer.broker_id, node.peer.incarnation_id);
        if db_get::<DeathRecord>(db, &dk)?.is_none() {
            let route_cleanup_state = if node.advertisement.mqtt_port != 0 {
                RouteCleanupState::Pending
            } else {
                RouteCleanupState::NotApplicable
            };
            let rec = DeathRecord {
                died_at_ms: now_ms,
                reason: DeathReason::Expired,
                route_cleanup_state,
            };
            batch_put(batch, &dk, &rec)?;
            batch.put(
                death_time_key(now_ms, node.peer.broker_id, node.peer.incarnation_id),
                [],
            );
            if route_cleanup_state == RouteCleanupState::Pending {
                batch.put(
                    route_cleanup_pending_key(node.peer.broker_id, node.peer.incarnation_id),
                    now_ms.to_be_bytes(),
                );
            }
        }
        counters.membership_epoch = counters.membership_epoch.saturating_add(1);
        if was_kafka {
            counters.kafka_epoch = counters.kafka_epoch.saturating_add(1);
        }
        settled += 1;
    }
    Ok(settled)
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    policy_rec: &mut BrokerPolicyRecord,
    counters: &mut BrokerCounters,
    req: &BrokerMutateRequest,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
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
            // Duplicate boot ID never allocates a second ID or overwrites a successor.
            if db_get::<BootLookupRecord>(db, &boot_key(boot_id))?.is_some() {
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

            let existing: Option<BrokerNodeRecord> = db_get(db, &node_key(broker_id))?;
            if requested_id.is_some() {
                let actual_prev = existing.as_ref().map(|n| n.peer);
                if actual_prev != *observed_peer {
                    return Ok(Err(BrokerError::Conflict {
                        current_version: counters.membership_epoch,
                    }));
                }
            } else if existing.is_some() {
                // Ensure automatic high-water mark stays strictly past all explicitly claimed IDs.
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
                let dk = death_key(prev.peer.broker_id, prev.peer.incarnation_id);
                if db_get::<DeathRecord>(db, &dk)?.is_none() {
                    let route_cleanup_state = if prev.advertisement.mqtt_port != 0 {
                        RouteCleanupState::Pending
                    } else {
                        RouteCleanupState::NotApplicable
                    };
                    let death = DeathRecord {
                        died_at_ms: now_ms,
                        reason: DeathReason::Replaced,
                        route_cleanup_state,
                    };
                    ops.put(dk, &death)?;
                    ops.put_raw(
                        death_time_key(now_ms, prev.peer.broker_id, prev.peer.incarnation_id),
                        Vec::new(),
                    );
                    if route_cleanup_state == RouteCleanupState::Pending {
                        ops.put_raw(
                            route_cleanup_pending_key(
                                prev.peer.broker_id,
                                prev.peer.incarnation_id,
                            ),
                            now_ms.to_be_bytes().to_vec(),
                        );
                    }
                }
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
                    if prev_kafka_join_epoch != 0 {
                        ops.delete(kafka_join_key(prev_kafka_join_epoch, broker_id));
                    }
                    new_kafka_join_epoch = next_kafka_epoch;
                    ops.put_raw(kafka_join_key(new_kafka_join_epoch, broker_id), Vec::new());
                }
            }

            if advertisement.mqtt_port != 0 && !policy_rec.ever_served_mqtt {
                policy_rec.ever_served_mqtt = true;
                ops.put(KEY_POLICY.to_vec(), policy_rec)?;
            }

            let peer = Peer {
                broker_id,
                incarnation_id: *incarnation_id,
            };
            let record = BrokerNodeRecord {
                peer,
                boot_id,
                advertisement: advertisement.clone(),
                state: BrokerNodeState::Alive,
                last_renewal_ms: now_ms,
                renewal_seq: 0,
                last_kafka_join_epoch: new_kafka_join_epoch,
            };
            ops.put(node_key(broker_id), &record)?;
            ops.put(
                boot_key(boot_id),
                &BootLookupRecord {
                    broker_id,
                    incarnation_id: *incarnation_id,
                },
            )?;

            Ok(Ok(BrokerResult::Register(RegisterOutcome {
                peer,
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
            let Some(mut node): Option<BrokerNodeRecord> = db_get(db, &node_key(peer.broker_id))?
            else {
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
                // Same-sequence replay returns original timestamp without extending TTL.
                return Ok(Ok(BrokerResult::Renew(RenewOutcome {
                    renewal_seq: node.renewal_seq,
                    committed_at_ms: node.last_renewal_ms,
                    membership_epoch: counters.membership_epoch,
                    kafka_epoch: counters.kafka_epoch,
                })));
            }
            node.renewal_seq = *seq;
            node.last_renewal_ms = now_ms;
            ops.put(node_key(peer.broker_id), &node)?;
            Ok(Ok(BrokerResult::Renew(RenewOutcome {
                renewal_seq: node.renewal_seq,
                committed_at_ms: now_ms,
                membership_epoch: counters.membership_epoch,
                kafka_epoch: counters.kafka_epoch,
            })))
        }
        BrokerMutation::Stop => {
            let BrokerCaller::Registered(peer) = req.caller else {
                return Ok(Err(BrokerError::Fenced));
            };
            let Some(mut node): Option<BrokerNodeRecord> = db_get(db, &node_key(peer.broker_id))?
            else {
                return Ok(Err(BrokerError::Fenced));
            };
            if node.peer != peer {
                return Ok(Err(BrokerError::Fenced));
            }
            let dk = death_key(peer.broker_id, peer.incarnation_id);
            let died_at = if let Some(existing) = db_get::<DeathRecord>(db, &dk)? {
                existing.died_at_ms
            } else {
                let route_cleanup_state = if node.advertisement.mqtt_port != 0 {
                    RouteCleanupState::Pending
                } else {
                    RouteCleanupState::NotApplicable
                };
                let death = DeathRecord {
                    died_at_ms: now_ms,
                    reason: DeathReason::Stopped,
                    route_cleanup_state,
                };
                ops.put(dk, &death)?;
                ops.put_raw(
                    death_time_key(now_ms, peer.broker_id, peer.incarnation_id),
                    Vec::new(),
                );
                if route_cleanup_state == RouteCleanupState::Pending {
                    ops.put_raw(
                        route_cleanup_pending_key(peer.broker_id, peer.incarnation_id),
                        now_ms.to_be_bytes().to_vec(),
                    );
                }
                now_ms
            };
            if node.state == BrokerNodeState::Alive {
                let was_kafka = node.advertisement.kafka_port != 0;
                node.state = BrokerNodeState::Dead;
                ops.put(node_key(peer.broker_id), &node)?;
                counters.membership_epoch = counters.membership_epoch.saturating_add(1);
                if was_kafka {
                    counters.kafka_epoch = counters.kafka_epoch.saturating_add(1);
                }
            }
            Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                died_at_ms: Some(died_at),
                now_ms: now_ms.max(died_at),
            })))
        }
        BrokerMutation::ConfirmExpired { target } => {
            let dk = death_key(target.broker_id, target.incarnation_id);
            if let Some(existing) = db_get::<DeathRecord>(db, &dk)? {
                return Ok(Ok(BrokerResult::DeathAndNow(DeathAndNowResult {
                    died_at_ms: Some(existing.died_at_ms),
                    now_ms: now_ms.max(existing.died_at_ms),
                })));
            }
            let mut route_cleanup_state = RouteCleanupState::NotApplicable;
            if let Some(mut node) = db_get::<BrokerNodeRecord>(db, &node_key(target.broker_id))?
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
                    route_cleanup_state = RouteCleanupState::Pending;
                }
                if node.state == BrokerNodeState::Alive {
                    let was_kafka = node.advertisement.kafka_port != 0;
                    node.state = BrokerNodeState::Dead;
                    ops.put(node_key(target.broker_id), &node)?;
                    counters.membership_epoch = counters.membership_epoch.saturating_add(1);
                    if was_kafka {
                        counters.kafka_epoch = counters.kafka_epoch.saturating_add(1);
                    }
                }
            }
            // Either `target` just transitioned to Dead (expired) or was already superseded /
            // removed (non-matching live successor left untouched). Record immutable death time.
            let death = DeathRecord {
                died_at_ms: now_ms,
                reason: DeathReason::Expired,
                route_cleanup_state,
            };
            ops.put(dk, &death)?;
            ops.put_raw(
                death_time_key(now_ms, target.broker_id, target.incarnation_id),
                Vec::new(),
            );
            if route_cleanup_state == RouteCleanupState::Pending {
                ops.put_raw(
                    route_cleanup_pending_key(target.broker_id, target.incarnation_id),
                    now_ms.to_be_bytes().to_vec(),
                );
            }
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
                // Never delete the currently active incarnation.
                if let Some(node) = db_get::<BrokerNodeRecord>(db, &node_key(cand.broker_id))?
                    && node.peer.incarnation_id == cand.incarnation_id
                    && node.state == BrokerNodeState::Alive
                {
                    continue;
                }
                let dk = death_key(cand.broker_id, cand.incarnation_id);
                let Some(existing): Option<DeathRecord> = db_get(db, &dk)? else {
                    continue;
                };
                if existing.died_at_ms != cand.died_at_ms || existing.died_at_ms >= cutoff {
                    continue;
                }
                // Retain death record until PS-KV route cleanup is acknowledged (`Done` or `NotApplicable`).
                if existing.route_cleanup_state == RouteCleanupState::Pending {
                    continue;
                }
                ops.delete(dk);
                ops.delete(death_time_key(
                    cand.died_at_ms,
                    cand.broker_id,
                    cand.incarnation_id,
                ));
                deleted += 1;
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

fn next_after_key(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next
}

//! RocksDB executor for Adaptive Trie Generalization (ATG) with commit-ordered `atg_head`
//! epochs, exact-before-generalized routing, threshold-0 child node creation, and pinned
//! `atg_epoch <= read_epoch` paging.

use std::io;

use partition_api::broker::algo::{atg_threshold_for_depth, derive_atg_child_node_id};
use partition_api::broker::{
    AtgBranchEntry, AtgBranchKind, AtgNamespaceRoot, AtgPage, AtgStreamSpec, AtgStreamState,
    BeginAtgStreamResult, BrokerCursor, BrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    MAX_BROKER_PAGE_ROWS, PendingAtgStreamRecord, PublishAtgStreamResult, ROOT_DOLLAR,
    ROOT_STANDARD, StepAtgResult,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode, WriteBatch};
use serde::{Deserialize, Serialize};

use super::{BatchOps, batch_put, db_get, snap_get};
use crate::broker::keys::{
    PREFIX_ATG_EPOCH, PREFIX_ATG_STREAM, atg_branch_key, atg_epoch_key, atg_node_key,
    atg_stream_id_key, atg_stream_key, parse_atg_epoch_key,
};
use crate::broker::{BrokerCounters, BrokerPolicyRecord};

const CURSOR_SCOPE_ATG_PAGE: u8 = 20;
const CURSOR_SCOPE_PENDING_ATG: u8 = 21;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AtgNodeRecord {
    pub node_id: u64,
    pub parent_node_id: u64,
    pub namespace: AtgNamespaceRoot,
    pub depth: u16,
    pub exact_child_count: u32,
    pub is_generalized: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct AtgBranchRecord {
    pub parent_node_id: u64,
    pub branch_kind: AtgBranchKind,
    pub segment: String,
    pub child_node_id: u64,
    pub atg_epoch: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct AtgStreamRecord {
    pub route_hash: u64,
    pub parent_node_id: u64,
    pub route_pattern: String,
    pub spec: AtgStreamSpec,
    pub state: AtgStreamState,
    pub stream_id: Option<u32>,
}

/// Seed the two disjoint ATG root nodes (`ROOT_STANDARD`, `ROOT_DOLLAR`) at cluster init.
pub(crate) fn seed_roots(batch: &mut WriteBatch) -> io::Result<()> {
    for (node_id, namespace) in [
        (ROOT_STANDARD, AtgNamespaceRoot::Standard),
        (ROOT_DOLLAR, AtgNamespaceRoot::SystemDollar),
    ] {
        let rec = AtgNodeRecord {
            node_id,
            parent_node_id: 0,
            namespace,
            depth: 0,
            exact_child_count: 0,
            is_generalized: false,
        };
        batch_put(batch, &atg_node_key(node_id), &rec)?;
    }
    Ok(())
}

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::ReadAtgPage { cursor } => {
            let (read_epoch, start_epoch) = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_ATG_PAGE || c.exclusive_last_key.len() != 8 {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let last =
                        u64::from_be_bytes(c.exclusive_last_key.as_ref().try_into().unwrap());
                    (c.read_version, last.saturating_add(1))
                }
                None => (counters.atg_head, 1),
            };

            let start_key = atg_epoch_key(start_epoch);
            let mut entries = Vec::new();
            let mut last_epoch = 0u64;
            let mut has_more = false;

            for item in snap.iterator(IteratorMode::From(&start_key, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_ATG_EPOCH) {
                    break;
                }
                let Some(epoch) = parse_atg_epoch_key(&k) else {
                    continue;
                };
                if epoch > read_epoch {
                    break;
                }
                if entries.len() >= MAX_BROKER_PAGE_ROWS {
                    has_more = true;
                    break;
                }
                let b: AtgBranchRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
                let terminal_stream_id = if b.branch_kind == AtgBranchKind::TerminalStream {
                    snap_get::<AtgStreamRecord>(snap, &atg_stream_key(b.child_node_id))?
                        .and_then(|s| s.stream_id)
                } else {
                    None
                };
                last_epoch = epoch;
                entries.push(AtgBranchEntry {
                    atg_epoch: epoch,
                    parent_node_id: b.parent_node_id,
                    branch_kind: b.branch_kind,
                    segment: b.segment,
                    child_node_id: b.child_node_id,
                    terminal_stream_id,
                });
            }

            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_ATG_PAGE,
                read_version: read_epoch,
                exclusive_last_key: last_epoch.to_be_bytes().to_vec().into(),
            });
            Ok(Ok(BrokerResult::AtgPage(AtgPage {
                read_epoch,
                entries,
                next,
            })))
        }
        BrokerQuery::ListPendingAtgStreams { cursor } => {
            let start = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_PENDING_ATG {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let mut k = c.exclusive_last_key.to_vec();
                    k.push(0);
                    k
                }
                None => PREFIX_ATG_STREAM.to_vec(),
            };
            let mut streams = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_ATG_STREAM) {
                    break;
                }
                let rec: AtgStreamRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
                if rec.state != AtgStreamState::Provisioning {
                    continue;
                }
                if streams.len() >= MAX_BROKER_PAGE_ROWS {
                    has_more = true;
                    break;
                }
                last_key = k.to_vec();
                streams.push(PendingAtgStreamRecord {
                    route_hash: rec.route_hash,
                    parent_node_id: rec.parent_node_id,
                    route_pattern: rec.route_pattern,
                    spec: rec.spec,
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_PENDING_ATG,
                read_version: 0,
                exclusive_last_key: last_key.into(),
            });
            Ok(Ok(BrokerResult::PendingAtgStreams { streams, next }))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported ATG query".into(),
        })),
    }
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    policy_rec: &BrokerPolicyRecord,
    counters: &mut BrokerCounters,
    op: &BrokerMutation,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match op {
        BrokerMutation::StepAtg {
            parent_node_id,
            namespace,
            depth,
            segment,
        } => {
            let mut parent = match db_get::<AtgNodeRecord>(db, &atg_node_key(*parent_node_id))? {
                Some(p) => p,
                None if *depth == 0 && *parent_node_id == namespace.root_node_id() => {
                    let root = AtgNodeRecord {
                        node_id: *parent_node_id,
                        parent_node_id: 0,
                        namespace: *namespace,
                        depth: 0,
                        exact_child_count: 0,
                        is_generalized: false,
                    };
                    ops.put(atg_node_key(*parent_node_id), &root)?;
                    root
                }
                None => return Ok(Err(BrokerError::NotFound)),
            };
            if parent.namespace != *namespace || parent.depth != *depth {
                return Ok(Err(BrokerError::Invalid {
                    message: "ATG parent namespace or depth mismatch".into(),
                }));
            }
            let Some(child_depth) = depth.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "ATG depth overflow".into(),
                }));
            };

            // 1. Exact-before-generalized check (even after generalization).
            let exact_bk =
                atg_branch_key(*parent_node_id, AtgBranchKind::ExactSegment as u8, segment);
            if let Some(exact) = db_get::<AtgBranchRecord>(db, &exact_bk)? {
                return Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                    child_node_id: exact.child_node_id,
                    used_wildcard: false,
                    atg_epoch: exact.atg_epoch,
                })));
            }

            // 2. Already generalized: route unseen sibling through `+` wildcard (no new epoch).
            if parent.is_generalized {
                let wild_id = derive_atg_child_node_id(
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    b"+",
                );
                let wild_epoch = ensure_branch_and_child(
                    db,
                    ops,
                    counters,
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    "+",
                    wild_id,
                    *namespace,
                    child_depth,
                )?;
                let wild_epoch = match wild_epoch {
                    Ok(e) => e,
                    Err(err) => return Ok(Err(err)),
                };
                return Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                    child_node_id: wild_id,
                    used_wildcard: true,
                    atg_epoch: wild_epoch,
                })));
            }

            // 3. Not yet generalized: consult depth threshold.
            let threshold = atg_threshold_for_depth(
                &policy_rec.policy.atg_generalize_thresholds,
                *depth as usize,
            );
            if threshold == 0 {
                let wild_id = derive_atg_child_node_id(
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    b"+",
                );
                let wild_epoch = match ensure_branch_and_child(
                    db,
                    ops,
                    counters,
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    "+",
                    wild_id,
                    *namespace,
                    child_depth,
                )? {
                    Ok(e) => e,
                    Err(err) => return Ok(Err(err)),
                };
                parent.is_generalized = true;
                ops.put(atg_node_key(*parent_node_id), &parent)?;
                return Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                    child_node_id: wild_id,
                    used_wildcard: true,
                    atg_epoch: wild_epoch,
                })));
            }

            // 4. Insert exact branch + child node; atomically generalize on reaching threshold.
            let exact_child = derive_atg_child_node_id(
                *parent_node_id,
                AtgBranchKind::ExactSegment,
                segment.as_bytes(),
            );
            let mut max_epoch = match ensure_branch_and_child(
                db,
                ops,
                counters,
                *parent_node_id,
                AtgBranchKind::ExactSegment,
                segment,
                exact_child,
                *namespace,
                child_depth,
            )? {
                Ok(e) => e,
                Err(err) => return Ok(Err(err)),
            };

            let new_count = parent.exact_child_count.saturating_add(1);
            parent.exact_child_count = new_count;
            if new_count >= threshold {
                parent.is_generalized = true;
                let wild_id = derive_atg_child_node_id(
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    b"+",
                );
                let wild_epoch = match ensure_branch_and_child(
                    db,
                    ops,
                    counters,
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    "+",
                    wild_id,
                    *namespace,
                    child_depth,
                )? {
                    Ok(e) => e,
                    Err(err) => return Ok(Err(err)),
                };
                max_epoch = max_epoch.max(wild_epoch);
            }
            ops.put(atg_node_key(*parent_node_id), &parent)?;
            Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                child_node_id: exact_child,
                used_wildcard: false,
                atg_epoch: max_epoch,
            })))
        }
        BrokerMutation::BeginAtgStream {
            parent_node_id,
            route_hash,
            route_pattern,
            spec,
        } => {
            let expected_hash =
                derive_atg_child_node_id(*parent_node_id, AtgBranchKind::TerminalStream, b"");
            if expected_hash != *route_hash {
                return Ok(Err(BrokerError::Invalid {
                    message: "route_hash does not match derived terminal ID".into(),
                }));
            }
            if db_get::<AtgNodeRecord>(db, &atg_node_key(*parent_node_id))?.is_none() {
                return Ok(Err(BrokerError::NotFound));
            }
            let sk = atg_stream_key(*route_hash);
            if let Some(existing) = db_get::<AtgStreamRecord>(db, &sk)? {
                if existing.parent_node_id != *parent_node_id
                    || existing.route_pattern != *route_pattern
                    || existing.spec != *spec
                {
                    return Ok(Err(BrokerError::Conflict { current_version: 0 }));
                }
                return Ok(Ok(BrokerResult::BeginAtgStream(BeginAtgStreamResult {
                    state: existing.state,
                    stream_id: existing.stream_id,
                    spec: existing.spec,
                })));
            }
            let rec = AtgStreamRecord {
                route_hash: *route_hash,
                parent_node_id: *parent_node_id,
                route_pattern: route_pattern.clone(),
                spec: *spec,
                state: AtgStreamState::Provisioning,
                stream_id: None,
            };
            ops.put(sk, &rec)?;
            Ok(Ok(BrokerResult::BeginAtgStream(BeginAtgStreamResult {
                state: AtgStreamState::Provisioning,
                stream_id: None,
                spec: *spec,
            })))
        }
        BrokerMutation::PublishAtgStream {
            parent_node_id,
            route_hash,
            stream_id,
        } => {
            let sk = atg_stream_key(*route_hash);
            let Some(mut rec) = db_get::<AtgStreamRecord>(db, &sk)? else {
                return Ok(Err(BrokerError::NotFound));
            };
            if rec.parent_node_id != *parent_node_id {
                return Ok(Err(BrokerError::Conflict { current_version: 0 }));
            }
            let (final_sid, won_race) = if let Some(existing_sid) = rec.stream_id {
                (existing_sid, existing_sid == *stream_id)
            } else {
                // Ensure stream_id is not already owned by another route_hash.
                let sid_key = atg_stream_id_key(*stream_id);
                if let Some(owner_hash) = db_get::<u64>(db, &sid_key)?
                    && owner_hash != *route_hash
                {
                    return Ok(Err(BrokerError::Exists));
                }
                rec.state = AtgStreamState::Ready;
                rec.stream_id = Some(*stream_id);
                ops.put(sk, &rec)?;
                ops.put(sid_key, route_hash)?;
                (*stream_id, true)
            };

            // Atomically attach TerminalStream branch (never detaches an existing terminal).
            let bk = atg_branch_key(*parent_node_id, AtgBranchKind::TerminalStream as u8, "");
            let epoch = if let Some(existing_b) = db_get::<AtgBranchRecord>(db, &bk)? {
                if existing_b.child_node_id != *route_hash {
                    return Ok(Err(BrokerError::Conflict {
                        current_version: existing_b.atg_epoch,
                    }));
                }
                existing_b.atg_epoch
            } else {
                let Some(next_epoch) = counters.atg_head.checked_add(1) else {
                    return Ok(Err(BrokerError::Capacity {
                        message: "atg_head counter exhausted".into(),
                    }));
                };
                counters.atg_head = next_epoch;
                let branch = AtgBranchRecord {
                    parent_node_id: *parent_node_id,
                    branch_kind: AtgBranchKind::TerminalStream,
                    segment: String::new(),
                    child_node_id: *route_hash,
                    atg_epoch: next_epoch,
                };
                ops.put(bk, &branch)?;
                ops.put(atg_epoch_key(next_epoch), &branch)?;
                next_epoch
            };

            Ok(Ok(BrokerResult::PublishAtgStream(PublishAtgStreamResult {
                stream_id: final_sid,
                won_race,
                atg_epoch: epoch,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported ATG mutation".into(),
        })),
    }
}

#[allow(clippy::too_many_arguments)]
fn ensure_branch_and_child(
    db: &DB,
    ops: &mut BatchOps,
    counters: &mut BrokerCounters,
    parent_node_id: u64,
    branch_kind: AtgBranchKind,
    segment: &str,
    child_node_id: u64,
    namespace: AtgNamespaceRoot,
    child_depth: u16,
) -> io::Result<Result<u64, BrokerError>> {
    let bk = atg_branch_key(parent_node_id, branch_kind as u8, segment);
    if let Some(existing) = db_get::<AtgBranchRecord>(db, &bk)? {
        if existing.child_node_id != child_node_id {
            return Ok(Err(BrokerError::Conflict {
                current_version: existing.atg_epoch,
            }));
        }
        return Ok(Ok(existing.atg_epoch));
    }

    // Verify child node does not collide with a different parent/namespace/depth.
    let ck = atg_node_key(child_node_id);
    if let Some(existing_child) = db_get::<AtgNodeRecord>(db, &ck)? {
        if existing_child.parent_node_id != parent_node_id
            || existing_child.namespace != namespace
            || existing_child.depth != child_depth
        {
            return Ok(Err(BrokerError::Conflict {
                current_version: counters.atg_head,
            }));
        }
    } else {
        let child = AtgNodeRecord {
            node_id: child_node_id,
            parent_node_id,
            namespace,
            depth: child_depth,
            exact_child_count: 0,
            is_generalized: false,
        };
        ops.put(ck, &child)?;
    }

    let Some(next_epoch) = counters.atg_head.checked_add(1) else {
        return Ok(Err(BrokerError::Capacity {
            message: "atg_head counter exhausted".into(),
        }));
    };
    counters.atg_head = next_epoch;
    let branch = AtgBranchRecord {
        parent_node_id,
        branch_kind,
        segment: segment.to_owned(),
        child_node_id,
        atg_epoch: next_epoch,
    };
    ops.put(bk, &branch)?;
    ops.put(atg_epoch_key(next_epoch), &branch)?;
    Ok(Ok(next_epoch))
}

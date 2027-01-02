//! MySQL executor for Adaptive Trie Generalization (ATG) with commit-ordered `atg_head`
//! epochs, exact-before-generalized routing, threshold-0 child node creation, and pinned
//! `atg_epoch <= read_epoch` paging.

use partition_api::broker::algo::{atg_threshold_for_depth, derive_atg_child_node_id};
use partition_api::broker::{
    AtgBranchEntry, AtgBranchKind, AtgNamespaceRoot, AtgPage, AtgStreamSpec, AtgStreamState,
    BeginAtgStreamResult, BrokerCursor, BrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    MAX_BROKER_PAGE_ROWS, PendingAtgStreamRecord, PublishAtgStreamResult, ROOT_DOLLAR,
    ROOT_STANDARD, StepAtgResult,
};
use sqlx::{MySql, MySqlConnection, Row, Transaction};

use crate::Result;
use crate::broker::{BrokerCounters, BrokerPolicyRecord};

const CURSOR_SCOPE_ATG_PAGE: u8 = 20;
const CURSOR_SCOPE_PENDING_ATG: u8 = 21;

pub(super) async fn seed_roots_conn(conn: &mut MySqlConnection) -> Result<()> {
    for (node_id, ns) in [
        (ROOT_STANDARD, AtgNamespaceRoot::Standard as u8),
        (ROOT_DOLLAR, AtgNamespaceRoot::SystemDollar as u8),
    ] {
        sqlx::query(
            "INSERT IGNORE INTO pm_broker_atg_node
             (node_id, parent_node_id, namespace_root, depth, exact_child_count, is_generalized)
             VALUES (?, 0, ?, 0, 0, 0)",
        )
        .bind(node_id)
        .bind(ns)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

pub(super) async fn execute_query(
    tx: &mut Transaction<'_, MySql>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::ReadAtgPage { cursor } => {
            let (read_epoch, after_epoch) = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_ATG_PAGE || c.exclusive_last_key.len() != 8 {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let last =
                        u64::from_be_bytes(c.exclusive_last_key.as_ref().try_into().unwrap());
                    (c.read_version, last)
                }
                None => (counters.atg_head, 0),
            };
            let rows = sqlx::query(
                "SELECT b.atg_epoch, b.parent_node_id, b.branch_kind, b.segment,
                        b.child_node_id, s.stream_id
                 FROM pm_broker_atg_branch b
                 LEFT JOIN pm_broker_atg_stream s
                   ON b.branch_kind = 3 AND s.route_hash = b.child_node_id
                 WHERE b.atg_epoch > ? AND b.atg_epoch <= ?
                 ORDER BY b.atg_epoch ASC
                 LIMIT ?",
            )
            .bind(after_epoch)
            .bind(read_epoch)
            .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
            .fetch_all(&mut **tx)
            .await?;

            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut entries = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                let kind_raw: u8 = r.get("branch_kind");
                let Some(branch_kind) = AtgBranchKind::from_u8(kind_raw) else {
                    continue;
                };
                let seg_bytes: Vec<u8> = r.get("segment");
                entries.push(AtgBranchEntry {
                    atg_epoch: r.get("atg_epoch"),
                    parent_node_id: r.get("parent_node_id"),
                    branch_kind,
                    segment: String::from_utf8(seg_bytes).unwrap_or_default(),
                    child_node_id: r.get("child_node_id"),
                    terminal_stream_id: r.get("stream_id"),
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_ATG_PAGE,
                read_version: read_epoch,
                exclusive_last_key: entries
                    .last()
                    .unwrap()
                    .atg_epoch
                    .to_be_bytes()
                    .to_vec()
                    .into(),
            });
            Ok(Ok(BrokerResult::AtgPage(AtgPage {
                read_epoch,
                entries,
                next,
            })))
        }
        BrokerQuery::ListPendingAtgStreams { cursor } => {
            let after_hash: u64 = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_PENDING_ATG || c.exclusive_last_key.len() != 8 {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    u64::from_be_bytes(c.exclusive_last_key.as_ref().try_into().unwrap())
                }
                None => 0,
            };
            let rows = if cursor.is_none() {
                sqlx::query(
                    "SELECT route_hash, parent_node_id, route_pattern, spec_json
                     FROM pm_broker_atg_stream WHERE state = ?
                     ORDER BY route_hash ASC LIMIT ?",
                )
                .bind(AtgStreamState::Provisioning as u8)
                .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                .fetch_all(&mut **tx)
                .await?
            } else {
                sqlx::query(
                    "SELECT route_hash, parent_node_id, route_pattern, spec_json
                     FROM pm_broker_atg_stream WHERE state = ? AND route_hash > ?
                     ORDER BY route_hash ASC LIMIT ?",
                )
                .bind(AtgStreamState::Provisioning as u8)
                .bind(after_hash)
                .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                .fetch_all(&mut **tx)
                .await?
            };
            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut streams = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                let pat_b: Vec<u8> = r.get("route_pattern");
                let spec_b: Vec<u8> = r.get("spec_json");
                let spec: AtgStreamSpec = serde_json::from_slice(&spec_b)?;
                streams.push(PendingAtgStreamRecord {
                    route_hash: r.get("route_hash"),
                    parent_node_id: r.get("parent_node_id"),
                    route_pattern: String::from_utf8(pat_b).unwrap_or_default(),
                    spec,
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_PENDING_ATG,
                read_version: 0,
                exclusive_last_key: streams
                    .last()
                    .unwrap()
                    .route_hash
                    .to_be_bytes()
                    .to_vec()
                    .into(),
            });
            Ok(Ok(BrokerResult::PendingAtgStreams { streams, next }))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported ATG query".into(),
        })),
    }
}

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    policy_rec: &BrokerPolicyRecord,
    counters: &mut BrokerCounters,
    op: &BrokerMutation,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match op {
        BrokerMutation::StepAtg {
            parent_node_id,
            namespace,
            depth,
            segment,
        } => {
            // Note: `pm_broker_counters` (`atg_head`) is already locked FOR UPDATE by
            // `execute_mutation` before locking `pm_broker_atg_node` parent rows.
            let parent_row = sqlx::query(
                "SELECT namespace_root, depth, exact_child_count, is_generalized
                 FROM pm_broker_atg_node WHERE node_id = ? FOR UPDATE",
            )
            .bind(*parent_node_id)
            .fetch_optional(&mut **tx)
            .await?;

            let (p_ns, p_depth, exact_count, is_generalized): (u8, u16, u32, bool) =
                match parent_row {
                    Some(r) => (
                        r.get("namespace_root"),
                        r.get("depth"),
                        r.get("exact_child_count"),
                        r.get::<i8, _>("is_generalized") != 0,
                    ),
                    None => return Ok(Err(BrokerError::NotFound)),
                };
            if p_ns != *namespace as u8 || p_depth != *depth {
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
            let exact_row: Option<(u64, u64)> = sqlx::query_as(
                "SELECT child_node_id, atg_epoch FROM pm_broker_atg_branch
                 WHERE parent_node_id = ? AND branch_kind = ? AND segment = ?",
            )
            .bind(*parent_node_id)
            .bind(AtgBranchKind::ExactSegment as u8)
            .bind(segment.as_bytes())
            .fetch_optional(&mut **tx)
            .await?;
            if let Some((child_node_id, atg_epoch)) = exact_row {
                return Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                    child_node_id,
                    used_wildcard: false,
                    atg_epoch,
                })));
            }

            // 2. Already generalized: reuse `+` wildcard.
            if is_generalized {
                let wild_id = derive_atg_child_node_id(
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    b"+",
                );
                let wild_epoch = match ensure_branch_and_child_tx(
                    tx,
                    counters,
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    "+",
                    wild_id,
                    *namespace,
                    child_depth,
                )
                .await?
                {
                    Ok(e) => e,
                    Err(err) => return Ok(Err(err)),
                };
                return Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                    child_node_id: wild_id,
                    used_wildcard: true,
                    atg_epoch: wild_epoch,
                })));
            }

            // 3. Threshold 0: create `+` branch and child node immediately without exact count bump.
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
                let wild_epoch = match ensure_branch_and_child_tx(
                    tx,
                    counters,
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    "+",
                    wild_id,
                    *namespace,
                    child_depth,
                )
                .await?
                {
                    Ok(e) => e,
                    Err(err) => return Ok(Err(err)),
                };
                sqlx::query("UPDATE pm_broker_atg_node SET is_generalized = 1 WHERE node_id = ?")
                    .bind(*parent_node_id)
                    .execute(&mut **tx)
                    .await?;
                return Ok(Ok(BrokerResult::StepAtg(StepAtgResult {
                    child_node_id: wild_id,
                    used_wildcard: true,
                    atg_epoch: wild_epoch,
                })));
            }

            // 4. Insert exact child + increment; generalize atomically if reaching threshold.
            let exact_child = derive_atg_child_node_id(
                *parent_node_id,
                AtgBranchKind::ExactSegment,
                segment.as_bytes(),
            );
            let mut max_epoch = match ensure_branch_and_child_tx(
                tx,
                counters,
                *parent_node_id,
                AtgBranchKind::ExactSegment,
                segment,
                exact_child,
                *namespace,
                child_depth,
            )
            .await?
            {
                Ok(e) => e,
                Err(err) => return Ok(Err(err)),
            };

            let new_count = exact_count.saturating_add(1);
            let generalize_now = new_count >= threshold;
            if generalize_now {
                let wild_id = derive_atg_child_node_id(
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    b"+",
                );
                let wild_epoch = match ensure_branch_and_child_tx(
                    tx,
                    counters,
                    *parent_node_id,
                    AtgBranchKind::GeneralizedWildcard,
                    "+",
                    wild_id,
                    *namespace,
                    child_depth,
                )
                .await?
                {
                    Ok(e) => e,
                    Err(err) => return Ok(Err(err)),
                };
                max_epoch = max_epoch.max(wild_epoch);
            }
            sqlx::query(
                "UPDATE pm_broker_atg_node SET exact_child_count = ?, is_generalized = ?
                 WHERE node_id = ?",
            )
            .bind(new_count)
            .bind(i8::from(generalize_now))
            .bind(*parent_node_id)
            .execute(&mut **tx)
            .await?;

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
            let parent_exists: Option<i32> =
                sqlx::query_scalar("SELECT 1 FROM pm_broker_atg_node WHERE node_id = ? FOR SHARE")
                    .bind(*parent_node_id)
                    .fetch_optional(&mut **tx)
                    .await?;
            if parent_exists.is_none() {
                return Ok(Err(BrokerError::NotFound));
            }
            let existing = sqlx::query(
                "SELECT parent_node_id, route_pattern, spec_json, state, stream_id
                 FROM pm_broker_atg_stream WHERE route_hash = ? FOR UPDATE",
            )
            .bind(*route_hash)
            .fetch_optional(&mut **tx)
            .await?;
            if let Some(r) = existing {
                let ex_parent: u64 = r.get("parent_node_id");
                let ex_pat: Vec<u8> = r.get("route_pattern");
                let ex_spec: AtgStreamSpec =
                    serde_json::from_slice(&r.get::<Vec<u8>, _>("spec_json"))?;
                if ex_parent != *parent_node_id
                    || ex_pat.as_slice() != route_pattern.as_bytes()
                    || ex_spec != *spec
                {
                    return Ok(Err(BrokerError::Conflict { current_version: 0 }));
                }
                let state =
                    AtgStreamState::from_u8(r.get("state")).unwrap_or(AtgStreamState::Provisioning);
                let stream_id: Option<u32> = r.get("stream_id");
                return Ok(Ok(BrokerResult::BeginAtgStream(BeginAtgStreamResult {
                    state,
                    stream_id,
                    spec: ex_spec,
                })));
            }
            let spec_json = serde_json::to_vec(spec)?;
            sqlx::query(
                "INSERT INTO pm_broker_atg_stream
                 (route_hash, parent_node_id, route_pattern, spec_json, state, stream_id)
                 VALUES (?, ?, ?, ?, ?, NULL)",
            )
            .bind(*route_hash)
            .bind(*parent_node_id)
            .bind(route_pattern.as_bytes())
            .bind(&spec_json)
            .bind(AtgStreamState::Provisioning as u8)
            .execute(&mut **tx)
            .await?;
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
            let row = sqlx::query(
                "SELECT parent_node_id, stream_id FROM pm_broker_atg_stream
                 WHERE route_hash = ? FOR UPDATE",
            )
            .bind(*route_hash)
            .fetch_optional(&mut **tx)
            .await?;
            let Some(row) = row else {
                return Ok(Err(BrokerError::NotFound));
            };
            let stored_parent: u64 = row.get("parent_node_id");
            if stored_parent != *parent_node_id {
                return Ok(Err(BrokerError::Conflict { current_version: 0 }));
            }
            let existing_sid: Option<u32> = row.get("stream_id");
            let (final_sid, won_race) = if let Some(sid) = existing_sid {
                (sid, sid == *stream_id)
            } else {
                let owner: Option<u64> = sqlx::query_scalar(
                    "SELECT route_hash FROM pm_broker_atg_stream WHERE stream_id = ? FOR SHARE",
                )
                .bind(*stream_id)
                .fetch_optional(&mut **tx)
                .await?;
                if let Some(other_hash) = owner
                    && other_hash != *route_hash
                {
                    return Ok(Err(BrokerError::Exists));
                }
                sqlx::query(
                    "UPDATE pm_broker_atg_stream SET state = ?, stream_id = ?
                     WHERE route_hash = ?",
                )
                .bind(AtgStreamState::Ready as u8)
                .bind(*stream_id)
                .bind(*route_hash)
                .execute(&mut **tx)
                .await?;
                (*stream_id, true)
            };

            let existing_b: Option<(u64, u64)> = sqlx::query_as(
                "SELECT child_node_id, atg_epoch FROM pm_broker_atg_branch
                 WHERE parent_node_id = ? AND branch_kind = ? AND segment = ?",
            )
            .bind(*parent_node_id)
            .bind(AtgBranchKind::TerminalStream as u8)
            .bind(&[][..])
            .fetch_optional(&mut **tx)
            .await?;

            let epoch = if let Some((child, ep)) = existing_b {
                if child != *route_hash {
                    return Ok(Err(BrokerError::Conflict {
                        current_version: ep,
                    }));
                }
                ep
            } else {
                let Some(next_epoch) = counters.atg_head.checked_add(1) else {
                    return Ok(Err(BrokerError::Capacity {
                        message: "atg_head counter exhausted".into(),
                    }));
                };
                counters.atg_head = next_epoch;
                sqlx::query(
                    "INSERT INTO pm_broker_atg_branch
                     (parent_node_id, branch_kind, segment, child_node_id, atg_epoch)
                     VALUES (?, ?, ?, ?, ?)",
                )
                .bind(*parent_node_id)
                .bind(AtgBranchKind::TerminalStream as u8)
                .bind(&[][..])
                .bind(*route_hash)
                .bind(next_epoch)
                .execute(&mut **tx)
                .await?;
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
async fn ensure_branch_and_child_tx(
    tx: &mut Transaction<'_, MySql>,
    counters: &mut BrokerCounters,
    parent_node_id: u64,
    branch_kind: AtgBranchKind,
    segment: &str,
    child_node_id: u64,
    namespace: AtgNamespaceRoot,
    child_depth: u16,
) -> Result<std::result::Result<u64, BrokerError>> {
    let existing: Option<(u64, u64)> = sqlx::query_as(
        "SELECT child_node_id, atg_epoch FROM pm_broker_atg_branch
         WHERE parent_node_id = ? AND branch_kind = ? AND segment = ?",
    )
    .bind(parent_node_id)
    .bind(branch_kind as u8)
    .bind(segment.as_bytes())
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((ex_child, ep)) = existing {
        if ex_child != child_node_id {
            return Ok(Err(BrokerError::Conflict {
                current_version: ep,
            }));
        }
        return Ok(Ok(ep));
    }

    let existing_child: Option<(u64, u8, u16)> = sqlx::query_as(
        "SELECT parent_node_id, namespace_root, depth FROM pm_broker_atg_node
         WHERE node_id = ? FOR UPDATE",
    )
    .bind(child_node_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((ex_p, ex_ns, ex_d)) = existing_child {
        if ex_p != parent_node_id || ex_ns != namespace as u8 || ex_d != child_depth {
            return Ok(Err(BrokerError::Conflict {
                current_version: counters.atg_head,
            }));
        }
    } else {
        sqlx::query(
            "INSERT INTO pm_broker_atg_node
             (node_id, parent_node_id, namespace_root, depth, exact_child_count, is_generalized)
             VALUES (?, ?, ?, ?, 0, 0)",
        )
        .bind(child_node_id)
        .bind(parent_node_id)
        .bind(namespace as u8)
        .bind(child_depth)
        .execute(&mut **tx)
        .await?;
    }

    let Some(next_epoch) = counters.atg_head.checked_add(1) else {
        return Ok(Err(BrokerError::Capacity {
            message: "atg_head counter exhausted".into(),
        }));
    };
    counters.atg_head = next_epoch;
    sqlx::query(
        "INSERT INTO pm_broker_atg_branch
         (parent_node_id, branch_kind, segment, child_node_id, atg_epoch)
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind(parent_node_id)
    .bind(branch_kind as u8)
    .bind(segment.as_bytes())
    .bind(child_node_id)
    .bind(next_epoch)
    .execute(&mut **tx)
    .await?;
    Ok(Ok(next_epoch))
}

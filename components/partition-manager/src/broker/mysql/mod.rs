//! MySQL-backed broker metadata executor for PM with verified `REPEATABLE READ` isolation,
//! `FOR SHARE` leadership fencing, and ordered row locking.

mod atg;
mod bindings;
mod groups;
mod registry;
mod routes;
mod staging;
mod topics;

use std::time::Duration;

use partition_api::broker::algo::mutation_fingerprint;
use partition_api::broker::validate::validate_broker_call;
use partition_api::broker::{
    BrokerCall, BrokerCaller, BrokerError, BrokerMutateRequest, BrokerMutation, BrokerPolicy,
    BrokerQuery, BrokerReply, BrokerResult, Peer,
};
use sqlx::{Connection, MySql, MySqlConnection, MySqlPool, Row, Transaction};
use uuid::Uuid;

use crate::broker::{
    BrokerCounters, BrokerPolicyRecord, ReceiptRecord, is_peer_expired, validate_request_window,
};
use crate::{ClusterMismatchSnafu, InvalidConfigSnafu, LeaseLostSnafu, NotLeaderSnafu, Result};

/// Minimum remaining lease safety margin when admitting a broker transaction.
const LEASE_SAFETY_MARGIN_MICROS: i64 = 100_000;

/// Initialize PM MySQL schema under a schema-scoped advisory lock on one connection,
/// verify cluster identity, seed `pm_broker_policy` and `pm_broker_counters` if absent,
/// and validate `local_policy` against the persisted cluster policy.
pub async fn initialize_schema(
    pool: &MySqlPool,
    cluster: &str,
    local_policy: &BrokerPolicy,
    default_catalog_json: &[u8],
) -> Result<()> {
    let mut conn = pool.acquire().await?;
    let lock_name = format!("lake_pm_init_{}", cluster_hash_hex(cluster));
    let acquired: Option<i32> = sqlx::query_scalar("SELECT GET_LOCK(?, 30)")
        .bind(&lock_name)
        .fetch_one(&mut *conn)
        .await?;
    if acquired != Some(1) {
        return InvalidConfigSnafu {
            message: "timed out acquiring PM MySQL initialization advisory lock",
        }
        .fail();
    }

    let init_res: Result<()> = async {
        for raw_stmt in include_str!("../../../migrations/V1__initial_schema.sql").split(';') {
            let stmt = raw_stmt.trim();
            if stmt.is_empty() {
                continue;
            }
            sqlx::query(stmt).execute(&mut *conn).await?;
        }

        sqlx::query(
            "INSERT INTO partition_manager(singleton,cluster_id,candidate,catalog)
             VALUES(1,?,?,?) ON DUPLICATE KEY UPDATE singleton=1",
        )
        .bind(cluster.as_bytes())
        .bind(&[0u8; 16][..])
        .bind(default_catalog_json)
        .execute(&mut *conn)
        .await?;

        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT cluster_id FROM partition_manager WHERE singleton=1")
                .fetch_one(&mut *conn)
                .await?;
        if stored != cluster.as_bytes() {
            return ClusterMismatchSnafu {
                message: "schema belongs to another PM cluster",
            }
            .fail();
        }

        let ns_id = Uuid::new_v4();
        let thresholds_json = serde_json::to_vec(&local_policy.atg_generalize_thresholds)?;
        sqlx::query(
            "INSERT IGNORE INTO pm_broker_policy
             (singleton, namespace_id, broker_ttl_ms, atg_thresholds_json, max_clock_error_ms,
              mqtt_routes_table_id, mqtt_routes_buckets, kafka_group_payloads_table_id,
              kafka_group_payloads_buckets, offload_dev_rf, ever_served_mqtt)
             VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)",
        )
        .bind(ns_id.as_bytes().as_slice())
        .bind(local_policy.broker_ttl_ms)
        .bind(&thresholds_json)
        .bind(local_policy.max_clock_error_ms)
        .bind(local_policy.mqtt_routes_table_id)
        .bind(local_policy.mqtt_routes_buckets)
        .bind(local_policy.kafka_group_payloads_table_id)
        .bind(local_policy.kafka_group_payloads_buckets)
        .bind(local_policy.offload_dev_rf)
        .execute(&mut *conn)
        .await?;

        sqlx::query("INSERT IGNORE INTO pm_broker_counters (singleton) VALUES (1)")
            .execute(&mut *conn)
            .await?;

        atg::seed_roots_conn(&mut conn).await?;

        // Validate local policy matches persisted cluster policy.
        let stored_policy = load_policy_conn(&mut conn).await?;
        if stored_policy.policy != *local_policy {
            return InvalidConfigSnafu {
                message: "local [broker_metadata] config mismatches persisted PM BrokerPolicy",
            }
            .fail();
        }
        Ok(())
    }
    .await;

    let release_res = sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&lock_name)
        .execute(&mut *conn)
        .await;
    if release_res.is_err() {
        let _ = conn.detach().close().await;
    }

    init_res
}

fn cluster_hash_hex(cluster: &str) -> String {
    let d = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, cluster.as_bytes());
    let b = d.as_ref();
    format!("{:02x}{:02x}{:02x}{:02x}", b[0], b[1], b[2], b[3])
}

/// Verify session isolation level is `REPEATABLE-READ` before `BEGIN`, resetting or
/// discarding the session if it drifted (Section 3, MySQL execution step 3).
pub async fn checkout_repeatable_read(
    pool: &MySqlPool,
    statement_timeout: Duration,
) -> Result<sqlx::pool::PoolConnection<MySql>> {
    let mut conn = pool.acquire().await?;
    let iso: String = sqlx::query_scalar("SELECT @@session.transaction_isolation")
        .fetch_one(&mut *conn)
        .await?;
    if iso != "REPEATABLE-READ" {
        sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *conn)
            .await?;
        let recheck: String = sqlx::query_scalar("SELECT @@session.transaction_isolation")
            .fetch_one(&mut *conn)
            .await?;
        if recheck != "REPEATABLE-READ" {
            let _ = conn.detach().close().await;
            return InvalidConfigSnafu {
                message: "MySQL session refused REPEATABLE READ isolation level",
            }
            .fail();
        }
    }
    let lock_wait_secs = (statement_timeout.as_secs()).max(1);
    let _ = sqlx::query("SET SESSION innodb_lock_wait_timeout = ?")
        .bind(lock_wait_secs as i64)
        .execute(&mut *conn)
        .await;
    Ok(conn)
}

/// Acquire a shared lock (`FOR SHARE`) on the PM leadership row inside `tx`, verify candidate
/// and DB-time lease validity, and return `(term, db_now_ms)`.
pub(super) async fn fence_leadership_shared(
    tx: &mut Transaction<'_, MySql>,
    candidate: Uuid,
) -> Result<(u64, u64)> {
    let row: Option<(u64, u64)> = sqlx::query_as(
        "SELECT term, CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)
         FROM partition_manager
         WHERE singleton = 1 AND candidate = ?
           AND lease_until > TIMESTAMPADD(MICROSECOND, ?, NOW(6))
         FOR SHARE",
    )
    .bind(candidate.as_bytes().as_slice())
    .bind(LEASE_SAFETY_MARGIN_MICROS)
    .fetch_optional(&mut **tx)
    .await?;
    row.ok_or_else(|| NotLeaderSnafu.build())
}

/// Recheck lease validity against fresh DB time before committing a broker mutation.
pub(super) async fn recheck_leadership_before_commit(
    tx: &mut Transaction<'_, MySql>,
    candidate: Uuid,
    term: u64,
) -> Result<()> {
    let ok: Option<i32> = sqlx::query_scalar(
        "SELECT 1 FROM partition_manager
         WHERE singleton = 1 AND candidate = ? AND term = ? AND lease_until > NOW(6)
         FOR SHARE",
    )
    .bind(candidate.as_bytes().as_slice())
    .bind(term)
    .fetch_optional(&mut **tx)
    .await?;
    if ok.is_none() {
        return LeaseLostSnafu.fail();
    }
    Ok(())
}

async fn load_policy_conn(conn: &mut MySqlConnection) -> Result<BrokerPolicyRecord> {
    let row = sqlx::query(
        "SELECT namespace_id, broker_ttl_ms, atg_thresholds_json, max_clock_error_ms,
                mqtt_routes_table_id, mqtt_routes_buckets, kafka_group_payloads_table_id,
                kafka_group_payloads_buckets, offload_dev_rf, ever_served_mqtt
         FROM pm_broker_policy WHERE singleton = 1",
    )
    .fetch_one(conn)
    .await?;
    parse_policy_row(&row)
}

pub(super) async fn load_policy_tx(tx: &mut Transaction<'_, MySql>) -> Result<BrokerPolicyRecord> {
    let row = sqlx::query(
        "SELECT namespace_id, broker_ttl_ms, atg_thresholds_json, max_clock_error_ms,
                mqtt_routes_table_id, mqtt_routes_buckets, kafka_group_payloads_table_id,
                kafka_group_payloads_buckets, offload_dev_rf, ever_served_mqtt
         FROM pm_broker_policy WHERE singleton = 1",
    )
    .fetch_one(&mut **tx)
    .await?;
    parse_policy_row(&row)
}

fn parse_policy_row(row: &sqlx::mysql::MySqlRow) -> Result<BrokerPolicyRecord> {
    let ns_bytes: Vec<u8> = row.get("namespace_id");
    let namespace_id = Uuid::from_slice(&ns_bytes).map_err(|_| {
        InvalidConfigSnafu {
            message: "corrupt pm_broker_policy.namespace_id",
        }
        .build()
    })?;
    let thresholds_raw: Vec<u8> = row.get("atg_thresholds_json");
    let atg_generalize_thresholds: Vec<u32> = serde_json::from_slice(&thresholds_raw)?;
    Ok(BrokerPolicyRecord {
        policy: BrokerPolicy {
            broker_ttl_ms: row.get("broker_ttl_ms"),
            atg_generalize_thresholds,
            max_clock_error_ms: row.get("max_clock_error_ms"),
            mqtt_routes_table_id: row.get("mqtt_routes_table_id"),
            mqtt_routes_buckets: row.get("mqtt_routes_buckets"),
            kafka_group_payloads_table_id: row.get("kafka_group_payloads_table_id"),
            kafka_group_payloads_buckets: row.get("kafka_group_payloads_buckets"),
            offload_dev_rf: row.get("offload_dev_rf"),
        },
        namespace_id,
        ever_served_mqtt: row.get::<i8, _>("ever_served_mqtt") != 0,
    })
}

pub(super) async fn load_counters_tx(
    tx: &mut Transaction<'_, MySql>,
    for_update: bool,
) -> Result<BrokerCounters> {
    let sql = if for_update {
        "SELECT time_floor_ms, replay_floor_ms, membership_epoch, kafka_epoch, next_broker_id,
                topic_visibility_revision, bindings_revision, groups_revision, atg_head,
                next_provision_seq, next_producer_id, next_staged_version, next_binding_id
         FROM pm_broker_counters WHERE singleton = 1 FOR UPDATE"
    } else {
        "SELECT time_floor_ms, replay_floor_ms, membership_epoch, kafka_epoch, next_broker_id,
                topic_visibility_revision, bindings_revision, groups_revision, atg_head,
                next_provision_seq, next_producer_id, next_staged_version, next_binding_id
         FROM pm_broker_counters WHERE singleton = 1"
    };
    let row = sqlx::query(sql).fetch_one(&mut **tx).await?;
    Ok(BrokerCounters {
        time_floor_ms: row.get("time_floor_ms"),
        replay_floor_ms: row.get("replay_floor_ms"),
        membership_epoch: row.get("membership_epoch"),
        kafka_epoch: row.get("kafka_epoch"),
        next_broker_id: row.get("next_broker_id"),
        topic_visibility_revision: row.get("topic_visibility_revision"),
        bindings_revision: row.get("bindings_revision"),
        groups_revision: row.get("groups_revision"),
        atg_head: row.get("atg_head"),
        next_provision_seq: row.get("next_provision_seq"),
        next_producer_id: row.get("next_producer_id"),
        next_staged_version: row.get("next_staged_version"),
        next_binding_id: row.get("next_binding_id"),
    })
}

pub(super) async fn save_counters_tx(
    tx: &mut Transaction<'_, MySql>,
    c: &BrokerCounters,
) -> Result<()> {
    sqlx::query(
        "UPDATE pm_broker_counters SET
            time_floor_ms = ?, replay_floor_ms = ?, membership_epoch = ?, kafka_epoch = ?,
            next_broker_id = ?, topic_visibility_revision = ?, bindings_revision = ?,
            groups_revision = ?, atg_head = ?, next_provision_seq = ?,
            next_producer_id = ?, next_staged_version = ?, next_binding_id = ?
         WHERE singleton = 1",
    )
    .bind(c.time_floor_ms)
    .bind(c.replay_floor_ms)
    .bind(c.membership_epoch)
    .bind(c.kafka_epoch)
    .bind(c.next_broker_id)
    .bind(c.topic_visibility_revision)
    .bind(c.bindings_revision)
    .bind(c.groups_revision)
    .bind(c.atg_head)
    .bind(c.next_provision_seq)
    .bind(c.next_producer_id)
    .bind(c.next_staged_version)
    .bind(c.next_binding_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Execute a linearizable read-only `BrokerQuery` against MySQL.
///
/// For `ListLive`, settles due expiries in bounded transactions first when any live peer
/// has exceeded `last_renewal + TTL + 2E`, while remaining a pure read when none are due.
pub async fn execute_query(
    pool: &MySqlPool,
    candidate: Uuid,
    lease: Duration,
    query: &BrokerQuery,
) -> Result<BrokerReply> {
    let stmt_timeout = (lease / 3).max(Duration::from_secs(1));
    if matches!(query, BrokerQuery::ListLive { .. }) {
        registry::settle_due_expiries_if_needed(pool, candidate, stmt_timeout, 64).await?;
    }

    let mut conn = checkout_repeatable_read(pool, stmt_timeout).await?;
    let mut tx = conn.begin().await?;
    // Acquire FOR SHARE BEFORE the first non-locking SELECT so InnoDB's MVCC snapshot is
    // strictly after leadership validation (never START TRANSACTION WITH CONSISTENT SNAPSHOT).
    let (_term, db_now_ms) = fence_leadership_shared(&mut tx, candidate).await?;
    let policy_rec = load_policy_tx(&mut tx).await?;
    let counters = load_counters_tx(&mut tx, false).await?;
    let eval_now = db_now_ms.max(counters.time_floor_ms);

    let outcome = match query {
        BrokerQuery::GetBrokerPolicy
        | BrokerQuery::GetRegistration { .. }
        | BrokerQuery::LookupBoot { .. }
        | BrokerQuery::ListLive { .. }
        | BrokerQuery::CheckRegistration { .. }
        | BrokerQuery::ClusterNow
        | BrokerQuery::DeathAndNow { .. }
        | BrokerQuery::ListDeathCandidates { .. } => {
            registry::execute_query(&mut tx, &policy_rec, &counters, query, eval_now).await?
        }
        BrokerQuery::GetTopic { .. }
        | BrokerQuery::ListTopics { .. }
        | BrokerQuery::GetTopicWork { .. }
        | BrokerQuery::ListPendingTopics { .. }
        | BrokerQuery::ListBindings { .. } => {
            topics::execute_query(&mut tx, &counters, query).await?
        }
        BrokerQuery::ReadAtgPage { .. } | BrokerQuery::ListPendingAtgStreams { .. } => {
            atg::execute_query(&mut tx, &counters, query).await?
        }
        BrokerQuery::ReadGroup { .. }
        | BrokerQuery::ListGroups { .. }
        | BrokerQuery::DescribeGroup { .. }
        | BrokerQuery::FetchOffsets { .. }
        | BrokerQuery::ListRetiredGroupUploads { .. } => {
            groups::execute_query(&mut tx, &counters, query, eval_now).await?
        }
        BrokerQuery::ListPendingRouteCleanups { .. } => {
            routes::execute_query(&mut tx, query).await?
        }
        BrokerQuery::ReadBlobChunk(req) => staging::execute_read_blob_chunk(&mut tx, req).await?,
    };

    let _ = tx.rollback().await;
    Ok(match outcome {
        Ok(result) => BrokerReply::Ok {
            result,
            replay: false,
        },
        Err(err) => BrokerReply::Rejected(err),
    })
}

/// Execute an atomic `BrokerMutateRequest` against MySQL with receipt idempotency,
/// ordered row locks, and pre-commit leadership recheck.
pub async fn execute_mutation(
    pool: &MySqlPool,
    candidate: Uuid,
    cluster: &str,
    lease: Duration,
    req: &BrokerMutateRequest,
) -> Result<BrokerReply> {
    if let Err(err) = validate_broker_call(cluster, &BrokerCall::Mutate(req.clone())) {
        return Ok(BrokerReply::Rejected(err));
    }
    let stmt_timeout = (lease / 3).max(Duration::from_secs(1));
    if matches!(
        req.op,
        BrokerMutation::AcquireGroup { .. }
            | BrokerMutation::BeginGroupUpload { .. }
            | BrokerMutation::AbortGroupUpload { .. }
            | BrokerMutation::PutGroupSnapshot { .. }
            | BrokerMutation::CommitOffsets { .. }
    ) {
        registry::settle_due_expiries_if_needed(pool, candidate, stmt_timeout, 64).await?;
    }
    let mut conn = checkout_repeatable_read(pool, stmt_timeout).await?;
    let mut tx = conn.begin().await?;
    let (term, db_now_ms) = fence_leadership_shared(&mut tx, candidate).await?;

    let mut policy_rec = load_policy_tx(&mut tx).await?;
    let mut counters = load_counters_tx(&mut tx, true).await?;
    let now_ms = db_now_ms.max(counters.time_floor_ms);

    // 1. Finite expiry window + replay floor check.
    if let Err(err) = validate_request_window(
        req.valid_until_ms,
        now_ms,
        counters.replay_floor_ms,
        &policy_rec.policy,
    ) {
        let _ = tx.rollback().await;
        return Ok(BrokerReply::Rejected(err));
    }

    // 2. Receipt lookup (first in lock order after leadership/counters).
    let fp = mutation_fingerprint(cluster, req);
    if let Some(prior) = load_receipt_tx(&mut tx, req.request_id).await? {
        let _ = tx.rollback().await;
        if prior.fingerprint != fp {
            return Ok(BrokerReply::Rejected(BrokerError::RequestMismatch));
        }
        return Ok(BrokerReply::Ok {
            result: prior.result,
            replay: true,
        });
    }

    // 3. Registered caller liveness check.
    if let BrokerCaller::Registered(peer) = req.caller
        && let Err(err) =
            verify_registered_caller_tx(&mut tx, peer, &policy_rec.policy, now_ms).await?
    {
        let _ = tx.rollback().await;
        return Ok(BrokerReply::Rejected(err));
    }

    // 4. Execute domain mutation.
    let outcome = match &req.op {
        BrokerMutation::Register { .. }
        | BrokerMutation::Renew { .. }
        | BrokerMutation::Stop
        | BrokerMutation::ConfirmExpired { .. }
        | BrokerMutation::CollectDeaths { .. } => {
            registry::apply_mutation(&mut tx, &mut policy_rec, &mut counters, req, now_ms).await?
        }
        BrokerMutation::BeginTopic { .. }
        | BrokerMutation::RecordPartition { .. }
        | BrokerMutation::PublishTopic { .. }
        | BrokerMutation::ChangeBindings { .. }
        | BrokerMutation::SetPartitionStrategy { .. }
        | BrokerMutation::AbortTopic { .. }
        | BrokerMutation::BeginDelete { .. }
        | BrokerMutation::RecordCreatesClosed { .. }
        | BrokerMutation::RecordStreamRemoved { .. }
        | BrokerMutation::PurgeTopicPage { .. }
        | BrokerMutation::FinishDelete { .. } => {
            topics::apply_mutation(
                &mut tx,
                &policy_rec,
                &mut counters,
                &req.caller,
                &req.op,
                now_ms,
            )
            .await?
        }
        BrokerMutation::StepAtg { .. }
        | BrokerMutation::BeginAtgStream { .. }
        | BrokerMutation::PublishAtgStream { .. } => {
            atg::apply_mutation(&mut tx, &policy_rec, &mut counters, &req.op).await?
        }
        BrokerMutation::AcquireGroup { .. }
        | BrokerMutation::BeginGroupUpload { .. }
        | BrokerMutation::AbortGroupUpload { .. }
        | BrokerMutation::PutGroupSnapshot { .. }
        | BrokerMutation::AckGroupUploadRetired { .. }
        | BrokerMutation::CommitOffsets { .. }
        | BrokerMutation::ReserveProducerBlock => {
            groups::apply_mutation(&mut tx, &policy_rec.policy, &mut counters, req, now_ms).await?
        }
        BrokerMutation::RecordRoutesCleared { .. } => routes::apply_mutation(&mut tx, req).await?,
        BrokerMutation::BeginVersion(_)
        | BrokerMutation::PutPart(_)
        | BrokerMutation::CommitVersion(_)
        | BrokerMutation::AbortVersion(_) => {
            staging::apply_mutation(&mut tx, &mut counters, &req.caller, &req.op, now_ms).await?
        }
    };

    match outcome {
        Ok(result) => {
            counters.time_floor_ms = now_ms;
            save_counters_tx(&mut tx, &counters).await?;
            insert_receipt_tx(&mut tx, req.request_id, &fp, req.valid_until_ms, &result).await?;
            recheck_leadership_before_commit(&mut tx, candidate, term).await?;
            tx.commit().await?;
            Ok(BrokerReply::Ok {
                result,
                replay: false,
            })
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Ok(BrokerReply::Rejected(err))
        }
    }
}

async fn load_receipt_tx(
    tx: &mut Transaction<'_, MySql>,
    request_id: Uuid,
) -> Result<Option<ReceiptRecord>> {
    let row = sqlx::query(
        "SELECT fingerprint, valid_until_ms, result_json
         FROM pm_broker_receipt WHERE request_id = ? FOR SHARE",
    )
    .bind(request_id.as_bytes().as_slice())
    .fetch_optional(&mut **tx)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let fp_vec: Vec<u8> = row.get("fingerprint");
    let fingerprint: [u8; 32] = fp_vec.try_into().map_err(|_| {
        InvalidConfigSnafu {
            message: "corrupt pm_broker_receipt.fingerprint",
        }
        .build()
    })?;
    let raw_result: Vec<u8> = row.get("result_json");
    let result: BrokerResult = serde_json::from_slice(&raw_result)?;
    Ok(Some(ReceiptRecord {
        fingerprint,
        valid_until_ms: row.get("valid_until_ms"),
        result,
    }))
}

async fn insert_receipt_tx(
    tx: &mut Transaction<'_, MySql>,
    request_id: Uuid,
    fingerprint: &[u8; 32],
    valid_until_ms: u64,
    result: &BrokerResult,
) -> Result<()> {
    let raw = serde_json::to_vec(result)?;
    sqlx::query(
        "INSERT INTO pm_broker_receipt (request_id, fingerprint, valid_until_ms, result_json)
         VALUES (?, ?, ?, ?)",
    )
    .bind(request_id.as_bytes().as_slice())
    .bind(fingerprint.as_slice())
    .bind(valid_until_ms)
    .bind(&raw)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn verify_registered_caller_tx(
    tx: &mut Transaction<'_, MySql>,
    peer: Peer,
    policy: &BrokerPolicy,
    now_ms: u64,
) -> Result<std::result::Result<(), BrokerError>> {
    let row: Option<(u64, u8, u64)> = sqlx::query_as(
        "SELECT incarnation_id, state, last_renewal_ms
         FROM pm_broker_node WHERE broker_id = ? FOR SHARE",
    )
    .bind(peer.broker_id)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((inc, state, last_renewal_ms)) = row else {
        return Ok(Err(BrokerError::Fenced));
    };
    if inc != peer.incarnation_id
        || state != partition_api::broker::BrokerNodeState::Alive as u8
        || is_peer_expired(last_renewal_ms, now_ms, policy)
    {
        return Ok(Err(BrokerError::Fenced));
    }
    Ok(Ok(()))
}

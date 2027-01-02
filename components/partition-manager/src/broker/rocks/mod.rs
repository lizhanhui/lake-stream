//! RocksDB-backed deterministic broker metadata state-machine executor for PM Raft.

mod atg;
mod bindings;
mod groups;
mod registry;
mod routes;
mod staging;
mod topics;

use std::io;

use partition_api::broker::algo::mutation_fingerprint;
use partition_api::broker::validate::validate_broker_call;
use partition_api::broker::{
    BrokerCall, BrokerCaller, BrokerError, BrokerMutation, BrokerNodeRecord, BrokerNodeState,
    BrokerPolicy, BrokerQuery, BrokerReply, BrokerResult, Peer,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode, WriteBatch};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::keys::{
    KEY_COUNTERS, KEY_POLICY, PREFIX_NODE, PREFIX_RECEIPT_EXPIRY, PREFIX_STAGE_EXPIRY,
    PREFIX_STAGE_META, PREFIX_STAGE_PART, node_key, parse_receipt_expiry_key, receipt_expiry_key,
    receipt_key, stage_meta_key, stage_part_key,
};
use super::{
    BrokerCounters, BrokerPolicyRecord, BrokerRaftCommand, ReceiptRecord, StagedVersionMeta,
    is_peer_expired, validate_request_window,
};

pub(crate) fn db_get<T: DeserializeOwned>(db: &DB, key: &[u8]) -> io::Result<Option<T>> {
    db.get(key)
        .map_err(io::Error::other)?
        .map(|raw| serde_json::from_slice(&raw).map_err(io::Error::other))
        .transpose()
}

pub(crate) fn snap_get<T: DeserializeOwned>(
    snap: &SnapshotWithThreadMode<'_, DB>,
    key: &[u8],
) -> io::Result<Option<T>> {
    snap.get(key)
        .map_err(io::Error::other)?
        .map(|raw| serde_json::from_slice(&raw).map_err(io::Error::other))
        .transpose()
}

pub(crate) fn batch_put<T: Serialize>(
    batch: &mut WriteBatch,
    key: &[u8],
    value: &T,
) -> io::Result<()> {
    let raw = serde_json::to_vec(value).map_err(io::Error::other)?;
    batch.put(key, raw);
    Ok(())
}

/// Read persisted `BrokerPolicyRecord` from RocksDB (used on startup/follower validation).
pub fn read_policy(db: &DB) -> io::Result<Option<BrokerPolicyRecord>> {
    db_get(db, KEY_POLICY)
}

/// Read persisted `BrokerCounters` from RocksDB.
pub fn read_counters(db: &DB) -> io::Result<BrokerCounters> {
    Ok(db_get(db, KEY_COUNTERS)?.unwrap_or_default())
}

/// Fast check whether any live broker node is past `last_renewal + TTL + 2E`.
pub fn has_due_expiries(snap: &SnapshotWithThreadMode<'_, DB>, now_ms: u64) -> io::Result<bool> {
    let Some(policy_rec): Option<BrokerPolicyRecord> = snap_get(snap, KEY_POLICY)? else {
        return Ok(false);
    };
    let counters: BrokerCounters = snap_get(snap, KEY_COUNTERS)?.unwrap_or_default();
    let eval_now = now_ms.max(counters.time_floor_ms);
    for item in snap.iterator(IteratorMode::From(PREFIX_NODE, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_NODE) {
            break;
        }
        let node: BrokerNodeRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
        if node.state == BrokerNodeState::Alive
            && is_peer_expired(node.last_renewal_ms, eval_now, &policy_rec.policy)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Check if an existing committed receipt exists for `request_id` (used for linearizable
/// prechecks before `client_write` so a new fence never masks a committed result).
pub fn lookup_receipt(
    snap: &SnapshotWithThreadMode<'_, DB>,
    request_id: uuid::Uuid,
) -> io::Result<Option<ReceiptRecord>> {
    snap_get(snap, &receipt_key(request_id))
}

/// Execute a linearizable read-only `BrokerQuery` against a RocksDB point-in-time snapshot.
pub fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    query: &BrokerQuery,
    now_ms: u64,
) -> io::Result<BrokerReply> {
    let Some(policy_rec): Option<BrokerPolicyRecord> = snap_get(snap, KEY_POLICY)? else {
        return Ok(BrokerReply::Rejected(BrokerError::Busy));
    };
    let counters: BrokerCounters = snap_get(snap, KEY_COUNTERS)?.unwrap_or_default();
    let eval_now = now_ms.max(counters.time_floor_ms);

    let outcome = match query {
        BrokerQuery::GetBrokerPolicy
        | BrokerQuery::GetRegistration { .. }
        | BrokerQuery::LookupBoot { .. }
        | BrokerQuery::ListLive { .. }
        | BrokerQuery::CheckRegistration { .. }
        | BrokerQuery::ClusterNow
        | BrokerQuery::DeathAndNow { .. }
        | BrokerQuery::ListDeathCandidates { .. } => {
            registry::execute_query(snap, &policy_rec, &counters, query, eval_now)?
        }
        BrokerQuery::GetTopic { .. }
        | BrokerQuery::ListTopics { .. }
        | BrokerQuery::GetTopicWork { .. }
        | BrokerQuery::ListPendingTopics { .. }
        | BrokerQuery::ListBindings { .. } => topics::execute_query(snap, &counters, query)?,
        BrokerQuery::ReadAtgPage { .. } | BrokerQuery::ListPendingAtgStreams { .. } => {
            atg::execute_query(snap, &counters, query)?
        }
        BrokerQuery::ReadGroup { .. }
        | BrokerQuery::ListGroups { .. }
        | BrokerQuery::DescribeGroup { .. }
        | BrokerQuery::FetchOffsets { .. }
        | BrokerQuery::ListRetiredGroupUploads { .. } => {
            groups::execute_query(snap, &counters, query, eval_now)?
        }
        BrokerQuery::ListPendingRouteCleanups { .. } => routes::execute_query(snap, query)?,
        BrokerQuery::ReadBlobChunk(req) => staging::execute_read_blob_chunk(snap, req)?,
    };

    Ok(match outcome {
        Ok(result) => BrokerReply::Ok {
            result,
            replay: false,
        },
        Err(err) => BrokerReply::Rejected(err),
    })
}

/// Apply one deterministic `BrokerRaftCommand` into `batch` against `db`.
///
/// Pure domain rejections do not mutate domain records or persist receipts, while the
/// caller still advances the Raft `applied` log ID.
pub fn apply_command(
    db: &DB,
    batch: &mut WriteBatch,
    expected_cluster: &str,
    local_policy: &BrokerPolicy,
    log_term: u64,
    cmd: BrokerRaftCommand,
) -> io::Result<(BrokerReply, bool /* policy_mismatch */)> {
    match cmd {
        BrokerRaftCommand::InitPolicy {
            cluster,
            policy,
            namespace_id,
            stamp_ms,
        } => {
            if cluster != expected_cluster {
                return Ok((
                    BrokerReply::Rejected(BrokerError::Invalid {
                        message: "cluster mismatch".into(),
                    }),
                    false,
                ));
            }
            if let Some(existing) = read_policy(db)? {
                let mismatch = existing.policy != *local_policy || existing.policy != policy;
                if mismatch {
                    return Ok((
                        BrokerReply::Rejected(BrokerError::Invalid {
                            message: "BrokerPolicy mismatch with persisted cluster policy".into(),
                        }),
                        true,
                    ));
                }
                return Ok((
                    BrokerReply::Ok {
                        result: BrokerResult::Ack,
                        replay: true,
                    },
                    false,
                ));
            }
            let mismatch = policy != *local_policy;
            let rec = BrokerPolicyRecord {
                policy,
                namespace_id,
                ever_served_mqtt: false,
            };
            let counters = BrokerCounters {
                time_floor_ms: stamp_ms,
                ..BrokerCounters::default()
            };
            batch_put(batch, KEY_POLICY, &rec)?;
            batch_put(batch, KEY_COUNTERS, &counters)?;
            atg::seed_roots(batch)?;
            Ok((
                BrokerReply::Ok {
                    result: BrokerResult::Ack,
                    replay: false,
                },
                mismatch,
            ))
        }
        BrokerRaftCommand::SettleExpiries {
            cluster,
            stamp_ms,
            max_count,
        } => {
            if cluster != expected_cluster {
                return Ok((BrokerReply::Rejected(BrokerError::Busy), false));
            }
            let Some(policy_rec) = read_policy(db)? else {
                return Ok((BrokerReply::Rejected(BrokerError::Busy), false));
            };
            let mut counters = read_counters(db)?;
            let now_ms = counters.time_floor_ms.max(stamp_ms);
            counters.time_floor_ms = now_ms;
            let settled = registry::settle_due_expiries(
                db,
                batch,
                &policy_rec.policy,
                &mut counters,
                now_ms,
                max_count,
            )?;
            if settled > 0 || counters.time_floor_ms != stamp_ms {
                batch_put(batch, KEY_COUNTERS, &counters)?;
            }
            Ok((
                BrokerReply::Ok {
                    result: BrokerResult::Ack,
                    replay: false,
                },
                false,
            ))
        }
        BrokerRaftCommand::GcExpired {
            cluster,
            stamp_ms,
            max_batch,
        } => {
            if cluster != expected_cluster {
                return Ok((BrokerReply::Rejected(BrokerError::Busy), false));
            }
            let Some(_policy_rec) = read_policy(db)? else {
                return Ok((BrokerReply::Rejected(BrokerError::Busy), false));
            };
            let mut counters = read_counters(db)?;
            let now_ms = counters.time_floor_ms.max(stamp_ms);
            counters.time_floor_ms = now_ms;
            gc_expired_receipts_and_staging(db, batch, &mut counters, now_ms, max_batch)?;
            batch_put(batch, KEY_COUNTERS, &counters)?;
            Ok((
                BrokerReply::Ok {
                    result: BrokerResult::Ack,
                    replay: false,
                },
                false,
            ))
        }
        BrokerRaftCommand::Mutate {
            cluster,
            term,
            stamp_ms,
            req,
        } => {
            if cluster != expected_cluster || term != log_term || log_term == 0 {
                return Ok((BrokerReply::Rejected(BrokerError::Busy), false));
            }
            if let Err(err) = validate_broker_call(&cluster, &BrokerCall::Mutate(req.clone())) {
                return Ok((BrokerReply::Rejected(err), false));
            }
            let Some(mut policy_rec) = read_policy(db)? else {
                return Ok((BrokerReply::Rejected(BrokerError::Busy), false));
            };
            let mut counters = read_counters(db)?;
            let now_ms = counters.time_floor_ms.max(stamp_ms);

            // 1. Check expiry / replay floor before receipt lookup (Section 2).
            if let Err(err) = validate_request_window(
                req.valid_until_ms,
                now_ms,
                counters.replay_floor_ms,
                &policy_rec.policy,
            ) {
                return Ok((BrokerReply::Rejected(err), false));
            }

            // 2. Check existing idempotency receipt before caller fencing (Section 2 & 3).
            let fp = mutation_fingerprint(&cluster, &req);
            if let Some(prior) = db_get::<ReceiptRecord>(db, &receipt_key(req.request_id))? {
                if prior.fingerprint != fp {
                    return Ok((BrokerReply::Rejected(BrokerError::RequestMismatch), false));
                }
                return Ok((
                    BrokerReply::Ok {
                        result: prior.result,
                        replay: true,
                    },
                    false,
                ));
            }

            // 3. Validate registered caller liveness against serialized state.
            if let BrokerCaller::Registered(peer) = req.caller
                && let Err(err) = verify_registered_caller(db, peer, &policy_rec.policy, now_ms)?
            {
                return Ok((BrokerReply::Rejected(err), false));
            }

            // 4. Execute domain transition into a buffered op list so pure rejections
            //    leave zero partial domain changes or receipts.
            let mut domain_ops = BatchOps::default();
            let outcome = match &req.op {
                BrokerMutation::Register { .. }
                | BrokerMutation::Renew { .. }
                | BrokerMutation::Stop
                | BrokerMutation::ConfirmExpired { .. }
                | BrokerMutation::CollectDeaths { .. } => registry::apply_mutation(
                    db,
                    &mut domain_ops,
                    &mut policy_rec,
                    &mut counters,
                    &req,
                    now_ms,
                )?,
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
                | BrokerMutation::FinishDelete { .. } => topics::apply_mutation(
                    db,
                    &mut domain_ops,
                    &policy_rec,
                    &mut counters,
                    &req.caller,
                    &req.op,
                    now_ms,
                )?,
                BrokerMutation::StepAtg { .. }
                | BrokerMutation::BeginAtgStream { .. }
                | BrokerMutation::PublishAtgStream { .. } => {
                    atg::apply_mutation(db, &mut domain_ops, &policy_rec, &mut counters, &req.op)?
                }
                BrokerMutation::AcquireGroup { .. }
                | BrokerMutation::BeginGroupUpload { .. }
                | BrokerMutation::AbortGroupUpload { .. }
                | BrokerMutation::PutGroupSnapshot { .. }
                | BrokerMutation::AckGroupUploadRetired { .. }
                | BrokerMutation::CommitOffsets { .. }
                | BrokerMutation::ReserveProducerBlock => groups::apply_mutation(
                    db,
                    &mut domain_ops,
                    &policy_rec.policy,
                    &mut counters,
                    &req,
                    now_ms,
                )?,
                BrokerMutation::RecordRoutesCleared { .. } => {
                    routes::apply_mutation(db, &mut domain_ops, &req)?
                }
                BrokerMutation::BeginVersion(_)
                | BrokerMutation::PutPart(_)
                | BrokerMutation::CommitVersion(_)
                | BrokerMutation::AbortVersion(_) => staging::apply_mutation(
                    db,
                    &mut domain_ops,
                    &mut counters,
                    &req.caller,
                    &req.op,
                    now_ms,
                )?,
            };

            match outcome {
                Ok(result) => {
                    counters.time_floor_ms = now_ms;
                    domain_ops.flush_into(batch);
                    batch_put(batch, KEY_COUNTERS, &counters)?;
                    let receipt = ReceiptRecord {
                        fingerprint: fp,
                        valid_until_ms: req.valid_until_ms,
                        result: result.clone(),
                    };
                    batch_put(batch, &receipt_key(req.request_id), &receipt)?;
                    batch.put(receipt_expiry_key(req.valid_until_ms, req.request_id), []);
                    Ok((
                        BrokerReply::Ok {
                            result,
                            replay: false,
                        },
                        false,
                    ))
                }
                Err(err) => Ok((BrokerReply::Rejected(err), false)),
            }
        }
    }
}

/// Buffered KV writes applied to a `rocksdb::WriteBatch` only when a mutation commits.
#[derive(Default)]
pub(crate) struct BatchOps {
    ops: Vec<BatchOp>,
}

enum BatchOp {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

impl BatchOps {
    pub(crate) fn put_raw(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.ops.push(BatchOp::Put(key, value));
    }

    pub(crate) fn put<T: Serialize>(&mut self, key: Vec<u8>, value: &T) -> io::Result<()> {
        let raw = serde_json::to_vec(value).map_err(io::Error::other)?;
        self.ops.push(BatchOp::Put(key, raw));
        Ok(())
    }

    pub(crate) fn delete(&mut self, key: Vec<u8>) {
        self.ops.push(BatchOp::Delete(key));
    }

    pub(crate) fn flush_into(self, batch: &mut WriteBatch) {
        for op in self.ops {
            match op {
                BatchOp::Put(k, v) => batch.put(k, v),
                BatchOp::Delete(k) => batch.delete(k),
            }
        }
    }
}

pub(crate) fn verify_registered_caller(
    db: &DB,
    peer: Peer,
    policy: &BrokerPolicy,
    now_ms: u64,
) -> io::Result<Result<(), BrokerError>> {
    let Some(node): Option<BrokerNodeRecord> = db_get(db, &node_key(peer.broker_id))? else {
        return Ok(Err(BrokerError::Fenced));
    };
    if node.peer != peer
        || node.state != BrokerNodeState::Alive
        || is_peer_expired(node.last_renewal_ms, now_ms, policy)
    {
        return Ok(Err(BrokerError::Fenced));
    }
    Ok(Ok(()))
}

fn gc_expired_receipts_and_staging(
    db: &DB,
    batch: &mut WriteBatch,
    counters: &mut BrokerCounters,
    now_ms: u64,
    max_batch: u32,
) -> io::Result<()> {
    let mut collected = 0u32;
    for item in db.iterator(IteratorMode::From(
        PREFIX_RECEIPT_EXPIRY,
        Direction::Forward,
    )) {
        if collected >= max_batch {
            break;
        }
        let (k, _) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_RECEIPT_EXPIRY) {
            break;
        }
        let Some((valid_until_ms, req_id)) = parse_receipt_expiry_key(&k) else {
            continue;
        };
        if valid_until_ms >= now_ms {
            break;
        }
        batch.delete(&k);
        batch.delete(receipt_key(req_id));
        counters.replay_floor_ms = counters.replay_floor_ms.max(valid_until_ms);
        collected += 1;
    }

    let mut stage_collected = 0u32;
    for item in db.iterator(IteratorMode::From(PREFIX_STAGE_EXPIRY, Direction::Forward)) {
        if stage_collected >= max_batch {
            break;
        }
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_STAGE_EXPIRY) {
            break;
        }
        let Some(rest) = k.strip_prefix(PREFIX_STAGE_EXPIRY) else {
            continue;
        };
        if rest.len() != 16 {
            continue;
        }
        let expires_at_ms = u64::from_be_bytes(rest[0..8].try_into().unwrap());
        if expires_at_ms >= now_ms {
            break;
        }
        let meta_key: Vec<u8> = v.to_vec();
        if let Some(meta) = db_get::<StagedVersionMeta>(db, &meta_key)? {
            let can_reclaim = if meta.kind == partition_api::broker::StagingKind::TopicBindings {
                !meta.claimed
            } else {
                !meta.committed
            };
            if can_reclaim {
                batch.delete(&meta_key);
                for ord in 0..meta.next_ordinal {
                    batch.delete(stage_part_key(
                        meta.kind,
                        &meta.owner_key,
                        meta.staged_version,
                        ord,
                    ));
                }
                if meta.kind == partition_api::broker::StagingKind::TopicBindings
                    && let Ok(tid) = uuid::Uuid::from_slice(&meta.owner_key)
                {
                    let b_prefix = super::keys::binding_gen_prefix(
                        partition_api::broker::BindingDestinationType::Stream as u8,
                        tid,
                        meta.staged_version,
                    );
                    for bi in db.iterator(IteratorMode::From(&b_prefix, Direction::Forward)) {
                        let (bk, _) = bi.map_err(io::Error::other)?;
                        if !bk.starts_with(&b_prefix) {
                            break;
                        }
                        batch.delete(&bk);
                    }
                }
            }
        }
        batch.delete(&k);
        let _ = (PREFIX_STAGE_META, PREFIX_STAGE_PART, stage_meta_key);
        stage_collected += 1;
    }
    Ok(())
}

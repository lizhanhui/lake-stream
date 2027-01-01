use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::future::join_all;
use partition_api::*;
use slatedb_wal::slatedb::{
    Db, WriteBatch, WriteHandle,
    config::{DurabilityLevel, PutOptions, ReadOptions, Ttl},
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};

use super::{
    codec,
    dead_gaps::{DeadGapIndex, OwnedWriteGapGuard},
    storage_error,
    store::{ShardMetrics, check_grant, now_ms},
};

pub(crate) const GROUP_COMMIT_QUEUE_CAP: usize = 1024;
const GROUP_COMMIT_MAX_REQUESTS: usize = 128;
const GROUP_COMMIT_MAX_WAL_BYTES: usize = slatedb_wal::MAX_FRAME_BYTES - 4096;

pub(crate) struct WriteRequest {
    pub(crate) prepared: codec::Prepared,
    pub(crate) ops: Vec<Mutation>,
    pub(crate) batch_bytes: u64,
    pub(crate) wal_delta_bytes: usize,
    pub(crate) reply: oneshot::Sender<Result<u64>>,
}

pub(crate) struct InFlightWriteGuard {
    in_flight: Arc<AtomicU64>,
    drain_notify: Arc<Notify>,
}

impl InFlightWriteGuard {
    pub(crate) fn new(in_flight: Arc<AtomicU64>, drain_notify: Arc<Notify>) -> Self {
        in_flight.fetch_add(1, Ordering::AcqRel);
        Self {
            in_flight,
            drain_notify,
        }
    }
}

impl Drop for InFlightWriteGuard {
    fn drop(&mut self) {
        if self.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drain_notify.notify_waiters();
        }
    }
}

pub(crate) struct GroupCommitContext {
    pub(crate) db: Arc<Db>,
    pub(crate) next_revision: u64,
    pub(crate) receipt_ttl_ms: u64,
    pub(crate) max_in_flight: usize,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) durable_revision: Arc<AtomicU64>,
    pub(crate) durable_tx: Arc<watch::Sender<u64>>,
    pub(crate) in_flight_writes: Arc<AtomicU64>,
    pub(crate) drain_notify: Arc<Notify>,
    pub(crate) grant_cell: Arc<RwLock<Option<Arc<RwLock<Instant>>>>>,
    pub(crate) metrics: Arc<ShardMetrics>,
    pub(crate) dead_gaps: Arc<DeadGapIndex>,
}

struct PendingDurableWave {
    handle: WriteHandle,
    gap_guard: OwnedWriteGapGuard,
    _inflight_guard: InFlightWriteGuard,
    _pipeline_permit: OwnedSemaphorePermit,
    waiters: Vec<(oneshot::Sender<Result<u64>>, u64, u64)>,
    highest_rev: u64,
    accepted_count: u64,
    total_batch_bytes: u64,
    write_started: Instant,
    grant: Option<Arc<RwLock<Instant>>>,
}

async fn read_memory(db: &Db, key: &[u8]) -> Result<Option<Bytes>> {
    let opts = ReadOptions {
        durability_filter: DurabilityLevel::Memory,
        ..Default::default()
    };
    db.get_with_options(key, &opts).await.map_err(storage_error)
}

fn decode_memory_meta(raw: Option<&Bytes>) -> Result<Option<(u64, Option<u64>)>> {
    match raw {
        Some(raw) => {
            let rev = codec::decode_revision(raw)?;
            let exp = codec::decode_expiry(raw)?;
            Ok(Some((rev, exp)))
        }
        None => Ok(None),
    }
}

pub(crate) async fn run_group_commit_loop(
    mut rx: mpsc::Receiver<WriteRequest>,
    ctx: GroupCommitContext,
) {
    let GroupCommitContext {
        db,
        mut next_revision,
        receipt_ttl_ms,
        max_in_flight,
        closed,
        durable_revision,
        durable_tx,
        in_flight_writes,
        drain_notify,
        grant_cell,
        metrics,
        dead_gaps,
    } = ctx;

    let pipeline_depth = max_in_flight.clamp(1, 5);
    let pipeline_slots = Arc::new(Semaphore::new(pipeline_depth));
    let (reaper_tx, reaper_rx) = mpsc::channel::<PendingDurableWave>(pipeline_depth);
    let reaper_closed = Arc::clone(&closed);
    let reaper_durable_rev = Arc::clone(&durable_revision);
    let reaper_durable_tx = Arc::clone(&durable_tx);
    let reaper_metrics = Arc::clone(&metrics);
    tokio::spawn(run_durability_reaper(
        reaper_rx,
        reaper_closed,
        reaper_durable_rev,
        reaper_durable_tx,
        reaper_metrics,
    ));

    let receipt_put_options = PutOptions {
        ttl: Ttl::ExpireAfterMillis(receipt_ttl_ms),
    };
    let mut carry: Option<WriteRequest> = None;

    while let Some(first) = match carry.take() {
        Some(req) => Some(req),
        None => rx.recv().await,
    } {
        let grant = grant_cell.read().unwrap().clone();
        if check_grant(grant.as_ref()).is_err() {
            let _ = first.reply.send(StaleRouteSnafu.fail());
            continue;
        }
        if closed.load(Ordering::Acquire) {
            let _ = first.reply.send(ClosedSnafu.fail());
            continue;
        }

        // Acquire a pipeline slot BEFORE gathering the wave so requests arriving while
        // all `pipeline_depth` WAL waves are in flight coalesce into the next wave!
        // At `pipeline_depth == 1`, this behaves identically to classic zero-linger
        // single-inflight group commit; at `2..=5`, wave N+1 overlaps prefetch + CAS +
        // MemTable write with wave N's ExtentNode WAL durability wait.
        let Ok(pipeline_permit) = Arc::clone(&pipeline_slots).acquire_owned().await else {
            let _ = first.reply.send(ClosedSnafu.fail());
            continue;
        };
        if closed.load(Ordering::Acquire) {
            let _ = first.reply.send(ClosedSnafu.fail());
            continue;
        }

        let mut wave = vec![first];
        let mut est_wal_bytes = 52 + 26 + codec::REVISION.len() + 8 + wave[0].wal_delta_bytes;
        while wave.len() < GROUP_COMMIT_MAX_REQUESTS {
            let Ok(next) = rx.try_recv() else { break };
            if est_wal_bytes.saturating_add(next.wal_delta_bytes) > GROUP_COMMIT_MAX_WAL_BYTES {
                carry = Some(next);
                break;
            }
            est_wal_bytes = est_wal_bytes.saturating_add(next.wal_delta_bytes);
            wave.push(next);
        }

        let now = match now_ms() {
            Ok(t) => t,
            Err(e) => {
                for req in wave {
                    let _ = req.reply.send(Err(storage_error(&e)));
                }
                continue;
            }
        };

        let mut merged_batch = WriteBatch::new();
        let mut put_keys: Vec<Bytes> = Vec::new();
        let mut staged_overlay: HashMap<Bytes, Option<(u64, Option<u64>)>> = HashMap::new();
        let mut staged_receipts: HashMap<Bytes, ([u8; 32], u64)> = HashMap::new();
        let mut waiters: Vec<(oneshot::Sender<Result<u64>>, u64, u64)> =
            Vec::with_capacity(wave.len());
        let mut highest_rev = next_revision;
        let mut total_batch_bytes = 0u64;
        let mut accepted_count = 0u64;

        // Prefetch all unique receipt and conditional keys across the wave in parallel.
        // This task is the sole writer to `db`, so `read_memory` observes all prior
        // pipelined MemTable mutations deterministically.
        let mut prefetch_keys: Vec<Bytes> = Vec::new();
        let mut seen_keys: HashSet<Bytes> = HashSet::new();
        for req in &wave {
            if seen_keys.insert(req.prepared.receipt.clone()) {
                prefetch_keys.push(req.prepared.receipt.clone());
            }
            for (op, key) in req.ops.iter().zip(&req.prepared.keys) {
                if !matches!(op.condition, Condition::Any) && seen_keys.insert(key.clone()) {
                    prefetch_keys.push(key.clone());
                }
            }
        }
        let prefetched_vals = join_all(prefetch_keys.iter().map(|k| read_memory(&db, k))).await;
        let mut prefetched: HashMap<Bytes, std::result::Result<Option<Bytes>, String>> =
            HashMap::with_capacity(prefetch_keys.len());
        for (k, res) in prefetch_keys.into_iter().zip(prefetched_vals) {
            prefetched.insert(k, res.map_err(|e| e.to_string()));
        }

        for req in wave {
            if check_grant(grant.as_ref()).is_err() {
                let _ = req.reply.send(StaleRouteSnafu.fail());
                continue;
            }
            if closed.load(Ordering::Acquire) {
                let _ = req.reply.send(ClosedSnafu.fail());
                continue;
            }

            // 1. Receipt dedup (check staged wave first, then prefetched MemTable/LSM).
            if let Some(&(saved_digest, saved_rev)) = staged_receipts.get(&req.prepared.receipt) {
                if saved_digest != req.prepared.digest {
                    let _ = req.reply.send(RequestMismatchSnafu.fail());
                } else {
                    metrics
                        .idempotent_replays_total
                        .fetch_add(1, Ordering::Relaxed);
                    waiters.push((req.reply, saved_rev, 0));
                }
                continue;
            }
            let receipt_val = match prefetched.get(&req.prepared.receipt) {
                Some(Ok(v)) => Ok(v.clone()),
                Some(Err(msg)) => Err(storage_error(msg)),
                None => read_memory(&db, &req.prepared.receipt).await,
            };
            match receipt_val {
                Ok(Some(mut saved)) => {
                    if saved.len() != 48 && saved.len() != 40 {
                        let _ = req.reply.send(
                            CorruptSnafu {
                                reason: "invalid request receipt",
                            }
                            .fail(),
                        );
                        continue;
                    }
                    let saved_digest = saved.split_to(32);
                    let saved_rev = saved.get_u64();
                    let expired = saved.len() == 8 && saved.get_u64() <= now;
                    if !expired {
                        if saved_digest.as_ref() != req.prepared.digest {
                            let _ = req.reply.send(RequestMismatchSnafu.fail());
                            continue;
                        }
                        let dur = durable_revision.clone();
                        let tx = durable_tx.clone();
                        let cls = closed.clone();
                        let g = grant.clone();
                        let m = metrics.clone();
                        tokio::spawn(async move {
                            match wait_durable_inner(&dur, &tx, &cls, g.as_ref(), saved_rev).await {
                                Ok(()) => {
                                    m.idempotent_replays_total.fetch_add(1, Ordering::Relaxed);
                                    let _ = req.reply.send(Ok(saved_rev));
                                }
                                Err(e) => {
                                    let _ = req.reply.send(Err(e));
                                }
                            }
                        });
                        continue;
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    let _ = req.reply.send(Err(e));
                    continue;
                }
            }

            // 2. Evaluate all conditions atomically against `staged_overlay` + prefetched state.
            let mut conflict: Option<usize> = None;
            let mut storage_err: Option<Error> = None;
            for (index, (op, key)) in req.ops.iter().zip(&req.prepared.keys).enumerate() {
                if matches!(op.condition, Condition::Any) {
                    continue;
                }
                let current = match staged_overlay.get(key) {
                    Some(entry) => *entry,
                    None => {
                        let meta = match prefetched.get(key) {
                            Some(Ok(raw)) => decode_memory_meta(raw.as_ref()),
                            Some(Err(msg)) => Err(storage_error(msg)),
                            None => match read_memory(&db, key).await {
                                Ok(raw) => decode_memory_meta(raw.as_ref()),
                                Err(e) => Err(e),
                            },
                        };
                        match meta {
                            Ok(entry) => entry,
                            Err(e) => {
                                storage_err = Some(e);
                                break;
                            }
                        }
                    }
                };
                let is_live = |entry: Option<(u64, Option<u64>)>| {
                    entry.filter(|(_, exp)| exp.is_none_or(|e| e > now))
                };
                let allowed = match op.condition {
                    Condition::Any => true,
                    Condition::Absent => is_live(current).is_none(),
                    Condition::Revision(n) => {
                        if op.is_delete() {
                            current.is_some_and(|(r, _)| r == n)
                        } else {
                            is_live(current).is_some_and(|(r, _)| r == n)
                        }
                    }
                };
                if !allowed {
                    conflict = Some(index);
                    break;
                }
            }
            if let Some(err) = storage_err {
                let _ = req.reply.send(Err(err));
                continue;
            }
            if let Some(index) = conflict {
                metrics.conflicts_total.fetch_add(1, Ordering::Relaxed);
                let _ = req.reply.send(ConflictSnafu { index }.fail());
                continue;
            }

            // 3. Allocate monotonic revision and fold mutations + receipt into `merged_batch`.
            let Some(revision) = next_revision.checked_add(1) else {
                let _ = req.reply.send(Err(invalid("revision exhausted")));
                continue;
            };
            next_revision = revision;
            highest_rev = revision;
            accepted_count += 1;
            total_batch_bytes += req.batch_bytes;

            for (op, key) in req.ops.into_iter().zip(req.prepared.keys) {
                match op.action {
                    MutationAction::Put(v) => {
                        put_keys.push(key.clone());
                        staged_overlay.insert(key.clone(), Some((revision, op.expires_at_ms)));
                        merged_batch.put_bytes(key, codec::encode(&v, revision, op.expires_at_ms));
                    }
                    MutationAction::Delete => {
                        staged_overlay.insert(key.clone(), None);
                        merged_batch.delete(&key);
                    }
                    MutationAction::Check => {}
                }
            }
            let mut receipt_val = BytesMut::with_capacity(48);
            receipt_val.extend_from_slice(&req.prepared.digest);
            receipt_val.put_u64(revision);
            receipt_val.put_u64(now.saturating_add(receipt_ttl_ms));
            staged_receipts.insert(
                req.prepared.receipt.clone(),
                (req.prepared.digest, revision),
            );
            merged_batch.put_bytes_with_options(
                req.prepared.receipt,
                receipt_val.freeze(),
                &receipt_put_options,
            );
            waiters.push((req.reply, revision, req.batch_bytes));
        }

        if accepted_count == 0 {
            continue;
        }
        merged_batch.put(codec::REVISION, highest_rev.to_be_bytes());

        // Punch every Put key out of `dead_gaps` BEFORE submitting to SlateDB and hold
        // the owned guard until after `await_durable()` in the FIFO durability reaper.
        let gap_guard = dead_gaps.begin_write_owned(&put_keys);

        // 4. Submit merged WriteBatch to SlateDB (updates MemTable + enqueues 1 WAL frame).
        let write_started = Instant::now();
        let handle = match db.write(merged_batch).await {
            Ok(h) => h,
            Err(e) => {
                closed.store(true, Ordering::Release);
                durable_tx.send_modify(|_| {});
                let msg = e.to_string();
                for (reply, _, _) in waiters {
                    let _ = reply.send(
                        StorageSnafu {
                            message: msg.clone(),
                        }
                        .fail(),
                    );
                }
                continue;
            }
        };

        // 5. Hand off to the ordered FIFO durability reaper holding both `InFlightWriteGuard`
        //    (so `PartitionStore::close` drains all pipelined waves) and `pipeline_permit`.
        let pending = PendingDurableWave {
            handle,
            gap_guard,
            _inflight_guard: InFlightWriteGuard::new(
                Arc::clone(&in_flight_writes),
                Arc::clone(&drain_notify),
            ),
            _pipeline_permit: pipeline_permit,
            waiters,
            highest_rev,
            accepted_count,
            total_batch_bytes,
            write_started,
            grant,
        };
        if let Err(mpsc::error::SendError(failed)) = reaper_tx.send(pending).await {
            closed.store(true, Ordering::Release);
            durable_tx.send_modify(|_| {});
            for (reply, _, _) in failed.waiters {
                let _ = reply.send(ClosedSnafu.fail());
            }
        }
    }
}

async fn run_durability_reaper(
    mut rx: mpsc::Receiver<PendingDurableWave>,
    closed: Arc<AtomicBool>,
    durable_revision: Arc<AtomicU64>,
    durable_tx: Arc<watch::Sender<u64>>,
    metrics: Arc<ShardMetrics>,
) {
    let mut fatal_error: Option<String> = None;

    while let Some(wave) = rx.recv().await {
        let PendingDurableWave {
            handle,
            gap_guard,
            _inflight_guard,
            _pipeline_permit,
            waiters,
            highest_rev,
            accepted_count,
            total_batch_bytes,
            write_started,
            grant,
        } = wave;

        if let Some(msg) = &fatal_error {
            // Fail closed on every queued wave after an earlier WAL durability failure.
            for (reply, _, _) in waiters {
                let _ = reply.send(
                    StorageSnafu {
                        message: msg.clone(),
                    }
                    .fail(),
                );
            }
            drop(gap_guard);
            continue;
        }

        if let Err(e) = handle.await_durable().await {
            closed.store(true, Ordering::Release);
            durable_tx.send_modify(|_| {});
            let msg = e.to_string();
            for (reply, _, _) in waiters {
                let _ = reply.send(
                    StorageSnafu {
                        message: msg.clone(),
                    }
                    .fail(),
                );
            }
            fatal_error = Some(msg);
            drop(gap_guard);
            continue;
        }

        let durable_us = write_started.elapsed().as_micros() as u64;
        drop(gap_guard);
        metrics
            .writes_total
            .fetch_add(accepted_count, Ordering::Relaxed);
        metrics
            .write_bytes_total
            .fetch_add(total_batch_bytes, Ordering::Relaxed);
        metrics
            .await_durable_us_total
            .fetch_add(durable_us, Ordering::Relaxed);
        metrics.await_durable_count.fetch_add(1, Ordering::Relaxed);
        metrics
            .await_durable_max_us
            .fetch_max(durable_us, Ordering::Relaxed);
        metrics
            .current_revision
            .fetch_max(highest_rev, Ordering::AcqRel);
        durable_revision.fetch_max(highest_rev, Ordering::AcqRel);
        durable_tx.send_modify(|r| *r = (*r).max(highest_rev));
        let grant_ok = check_grant(grant.as_ref());
        for (reply, rev, _) in waiters {
            let _ = reply.send(match &grant_ok {
                Ok(()) => Ok(rev),
                Err(_) => StaleRouteSnafu.fail(),
            });
        }
    }
}

pub(crate) async fn wait_durable_inner(
    durable_revision: &AtomicU64,
    durable_tx: &watch::Sender<u64>,
    closed: &AtomicBool,
    grant: Option<&Arc<RwLock<Instant>>>,
    target_rev: u64,
) -> Result<()> {
    if durable_revision.load(Ordering::Acquire) >= target_rev {
        check_grant(grant)?;
        return Ok(());
    }
    let mut rx = durable_tx.subscribe();
    loop {
        if durable_revision.load(Ordering::Acquire) >= target_rev {
            check_grant(grant)?;
            return Ok(());
        }
        if closed.load(Ordering::Acquire) {
            return ClosedSnafu.fail();
        }
        if rx.changed().await.is_err() {
            return ClosedSnafu.fail();
        }
    }
}

use std::collections::{HashMap, HashSet};
use std::sync::{
    Mutex as StdMutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, oneshot};
use uuid::Uuid;

use super::{
    Decision, Guard, Header, Message, Queue, Receipt, State, Store, Version, delete, index,
    message, put, retry,
};
use crate::{Error, Result, attributes};

const MAX_COALESCED_SEND_MSGS: usize = 64;
const MAX_COALESCED_DELETE_MSGS: usize = 48;
const MAX_TRACKED_TENANT_FLOORS: usize = 256;

/// Monotonic lower-bound scan cursors for a queue generation so `SCAN T/D/V/P/R`
/// seek directly past deleted SlateDB memtable tombstones in O(1) time.
#[derive(Default)]
pub(super) struct ScanFloors {
    generation: u64,
    pub(super) t_ts: u64,
    pub(super) d_ts: u64,
    pub(super) v_ts: u64,
    pub(super) p_turn: u64,
    pub(super) r_orders: HashMap<String, u64>,
}

impl ScanFloors {
    fn ensure_gen(&mut self, generation: u64) {
        if self.generation != generation {
            *self = Self {
                generation,
                ..Self::default()
            };
        }
    }

    pub(super) fn get_tag(&self, generation: u64, tag: u8) -> u64 {
        if self.generation != generation {
            return 0;
        }
        match tag {
            b'T' => self.t_ts,
            b'D' => self.d_ts,
            b'V' => self.v_ts,
            b'P' => self.p_turn,
            _ => 0,
        }
    }

    pub(super) fn advance_tag(&mut self, generation: u64, tag: u8, floor: u64) {
        self.ensure_gen(generation);
        let slot = match tag {
            b'T' => &mut self.t_ts,
            b'D' => &mut self.d_ts,
            b'V' => &mut self.v_ts,
            b'P' => &mut self.p_turn,
            _ => return,
        };
        if floor > *slot {
            *slot = floor;
        }
    }

    pub(super) fn reset_tag(&mut self, generation: u64, tag: u8) {
        if self.generation != generation {
            return;
        }
        match tag {
            b'T' => self.t_ts = 0,
            b'D' => self.d_ts = 0,
            b'V' => self.v_ts = 0,
            b'P' => self.p_turn = 0,
            _ => {}
        }
    }

    pub(super) fn get_ready(&self, generation: u64, tenant: &str) -> u64 {
        if self.generation != generation {
            return 0;
        }
        self.r_orders.get(tenant).copied().unwrap_or(0)
    }

    pub(super) fn advance_ready(&mut self, generation: u64, tenant: &str, floor: u64) {
        self.ensure_gen(generation);
        if self.r_orders.len() >= MAX_TRACKED_TENANT_FLOORS && !self.r_orders.contains_key(tenant) {
            self.r_orders.clear();
        }
        let slot = self.r_orders.entry(tenant.to_string()).or_insert(0);
        if floor > *slot {
            *slot = floor;
        }
    }

    pub(super) fn reset_ready(&mut self, generation: u64, tenant: &str) {
        if self.generation == generation {
            self.r_orders.remove(tenant);
        }
    }
}

pub(crate) struct SendItem {
    pub(super) id: Uuid,
    pub(super) pointer: super::Pointer,
    pub(super) sender: String,
    pub(super) tenant: String,
    pub(super) size: u64,
    pub(super) delay: Option<u64>,
}

struct PendingSend {
    generation: u64,
    started: Instant,
    items: Vec<SendItem>,
    reply: oneshot::Sender<Result<()>>,
}

struct PendingDelete {
    receipts: Vec<Receipt>,
    reply: oneshot::Sender<Result<()>>,
}

/// Per-queue broker-local coordinator that eliminates in-broker CAS thundering herds
/// on hot queues, tracks monotonic commit epochs to avoid stale cached headers,
/// maintains O(1) tombstone-skipping scan floors, and coalesces concurrent Standard
/// sends and deletes into single atomic KV `Decision` commits.
#[derive(Default)]
pub(crate) struct QueueCoordinator {
    pub(super) commit_lock: AsyncMutex<()>,
    pub(super) commit_epoch: AtomicU64,
    pub(super) floors: StdMutex<ScanFloors>,
    pending_sends: StdMutex<Vec<PendingSend>>,
    pending_deletes: StdMutex<Vec<PendingDelete>>,
}

impl QueueCoordinator {
    pub(super) fn note_commit(&self) {
        self.commit_epoch.fetch_add(1, Ordering::Release);
    }
    fn drain_sends(&self) -> Vec<PendingSend> {
        let mut queue = self.pending_sends.lock().unwrap();
        if queue.is_empty() {
            return Vec::new();
        }
        let mut taken = Vec::new();
        let mut count = 0usize;
        let mut split = 0usize;
        for entry in queue.iter() {
            if split > 0 && count + entry.items.len() > MAX_COALESCED_SEND_MSGS {
                break;
            }
            count += entry.items.len();
            split += 1;
        }
        taken.extend(queue.drain(..split));
        taken
    }

    fn drain_deletes(&self) -> Vec<PendingDelete> {
        let mut queue = self.pending_deletes.lock().unwrap();
        if queue.is_empty() {
            return Vec::new();
        }
        let mut taken = Vec::new();
        let mut count = 0usize;
        let mut split = 0usize;
        for entry in queue.iter() {
            if split > 0 && count + entry.receipts.len() > MAX_COALESCED_DELETE_MSGS {
                break;
            }
            count += entry.receipts.len();
            split += 1;
        }
        taken.extend(queue.drain(..split));
        taken
    }
}

impl Store {
    pub(super) async fn commit_standard_sends(
        &self,
        q: &Queue,
        generation: u64,
        started: Instant,
        items: Vec<SendItem>,
        initial_guard: Option<Version<Guard>>,
        initial_header: Option<(u64, Version<Header>)>,
    ) -> Result<()> {
        let coord = self.coordinator(q.id);
        let (tx, mut rx) = oneshot::channel();
        coord.pending_sends.lock().unwrap().push(PendingSend {
            generation,
            started,
            items,
            reply: tx,
        });
        let _lock = coord.commit_lock.lock().await;
        if let Ok(result) = rx.try_recv() {
            return result;
        }
        let mut seed_guard = initial_guard;
        // Only reuse pre-append Header if no other commit ran on this queue while we appended/waited.
        let mut seed_header = initial_header.and_then(|(epoch, h)| {
            (coord.commit_epoch.load(Ordering::Acquire) == epoch).then_some(h)
        });
        loop {
            let wave = coord.drain_sends();
            if wave.is_empty() {
                break;
            }
            let wave_res = self
                .commit_send_wave(q, &wave, seed_guard.take(), seed_header.take())
                .await;
            match wave_res {
                Ok(()) => {
                    coord.note_commit();
                    for req in wave {
                        let _ = req.reply.send(Ok(()));
                    }
                }
                Err(_) if wave.len() > 1 => {
                    // Fall back to per-request commits so one bad or over-limit caller
                    // cannot fail unrelated callers in the same wave.
                    for req in wave {
                        let single = [req];
                        let r = self.commit_send_wave(q, &single, None, None).await;
                        if r.is_ok() {
                            coord.note_commit();
                        }
                        let [req] = single;
                        let _ = req.reply.send(r);
                    }
                }
                Err(err) => {
                    for req in wave {
                        let _ = req.reply.send(Err(err));
                    }
                }
            }
            if let Ok(result) = rx.try_recv() {
                return result;
            }
        }
        rx.await.unwrap_or(Err(Error::ServiceUnavailable))
    }

    async fn commit_send_wave(
        &self,
        q: &Queue,
        wave: &[PendingSend],
        initial_guard: Option<Version<Guard>>,
        initial_header: Option<Version<Header>>,
    ) -> Result<()> {
        let cached_guard = StdMutex::new(initial_guard);
        let cached_header = StdMutex::new(initial_header);
        let count: u64 = wave.iter().map(|r| r.items.len() as u64).sum();
        retry(|| async {
            let cached_g = cached_guard.lock().unwrap().take();
            let cached_h = cached_header.lock().unwrap().take();
            let guard = match cached_g {
                Some(g) => g,
                None => self.guard(q).await?,
            };
            for req in wave {
                if guard.value.generation != req.generation
                    || req.started.elapsed() >= Duration::from_secs(30)
                {
                    return Err(Error::ServiceUnavailable);
                }
                for item in &req.items {
                    if item.size > guard.value.spec.maximum as u64 {
                        return Err(Error::InvalidParameterValue);
                    }
                }
            }
            let mut d = match cached_h {
                Some(h) if wave.len() == 1 => Decision::from_header(q, &guard, h),
                _ => self.decision(q, &guard).await?,
            };
            let sent = self.now()?;
            for req in wave {
                for item in &req.items {
                    d.h.value.live_bytes =
                        d.h.value
                            .live_bytes
                            .checked_add(item.size)
                            .filter(|bytes| *bytes <= self.max_live_bytes)
                            .ok_or(Error::OverLimit)?;
                    let delay = item.delay.unwrap_or(guard.value.spec.delay);
                    let state = if delay == 0 {
                        State::Ready(d.h.value.next())
                    } else {
                        State::Delayed(sent + delay * 1000)
                    };
                    let m = Message {
                        id: item.id,
                        fifo: None,
                        pointer: item.pointer.clone(),
                        sender: item.sender.clone(),
                        tenant: item.tenant.clone(),
                        sent,
                        size: item.size,
                        state,
                        count: 0,
                        local_count: 0,
                        source_arn: None,
                        first: 0,
                        start: 0,
                        nonce: Uuid::nil(),
                    };
                    d.insert(&m, None)?;
                    d.ops.push(put(
                        q.group.key(index(d.g, b'T', sent, item.id)),
                        &item.id,
                        None,
                    )?);
                }
            }
            d.finish(self).await?;
            self.stats.published.fetch_add(count, Ordering::Relaxed);
            Ok(())
        })
        .await
    }

    pub(super) async fn commit_standard_deletes(
        &self,
        q: &Queue,
        receipts: Vec<Receipt>,
        initial_guard: Option<Version<Guard>>,
    ) -> Result<()> {
        let coord = self.coordinator(q.id);
        let (tx, mut rx) = oneshot::channel();
        coord.pending_deletes.lock().unwrap().push(PendingDelete {
            receipts,
            reply: tx,
        });
        let _lock = coord.commit_lock.lock().await;
        if let Ok(result) = rx.try_recv() {
            return result;
        }
        let mut seed_guard = initial_guard;
        loop {
            let wave = coord.drain_deletes();
            if wave.is_empty() {
                break;
            }
            let res = self.commit_delete_wave(q, &wave, seed_guard.take()).await;
            if res.is_ok() {
                coord.note_commit();
            }
            for req in wave {
                let _ = req.reply.send(res);
            }
            if let Ok(result) = rx.try_recv() {
                return result;
            }
        }
        rx.await.unwrap_or(Err(Error::ServiceUnavailable))
    }

    async fn commit_delete_wave(
        &self,
        q: &Queue,
        wave: &[PendingDelete],
        initial_guard: Option<Version<Guard>>,
    ) -> Result<()> {
        let cached_guard = StdMutex::new(initial_guard);
        retry(|| async {
            let cached = cached_guard.lock().unwrap().take();
            let guard = match cached {
                Some(g) => g,
                None => self.guard(q).await?,
            };
            let g = guard.value.generation;
            let h_fut = self.required::<Header>(q.group.key(super::row(g, b'H')));
            let mut active_receipts = Vec::new();
            let mut seen_ids = HashSet::new();
            for req in wave {
                for r in &req.receipts {
                    if r.generation == g && seen_ids.insert(r.id) {
                        active_receipts.push(r);
                    }
                }
            }
            if active_receipts.is_empty() {
                return Ok(());
            }
            let msg_keys = active_receipts
                .iter()
                .map(|r| message(q, g, r.id))
                .collect::<Vec<_>>();
            let (h, records) = tokio::try_join!(h_fut, self.get_many::<Message>(msg_keys))?;
            let now = self.now()?;
            let cutoff = guard.value.cutoff(now);
            let mut live = Vec::new();
            for (r, rec) in active_receipts.into_iter().zip(records) {
                let Some(v) = rec else {
                    continue;
                };
                let m = &v.value;
                let State::Leased(until) = m.state else {
                    continue;
                };
                if m.nonce != r.nonce || m.count != r.count || now >= until || m.sent <= cutoff {
                    continue;
                }
                live.push(v);
            }
            if live.is_empty() {
                return Ok(());
            }
            let t_keys = live
                .iter()
                .map(|v| q.group.key(index(g, b'T', v.value.sent, v.value.id)))
                .collect::<Vec<_>>();
            let t_records = self.get_many::<Uuid>(t_keys.clone()).await?;
            let mut d = Decision::from_header(q, &guard, h);
            for ((v, t_key), t_rec) in live.into_iter().zip(t_keys).zip(t_records) {
                let entry = t_rec.ok_or(Error::Conflict)?;
                if entry.value != v.value.id {
                    return Err(Error::ServiceUnavailable);
                }
                d.remove(&v.value, v.rev)?;
                d.h.value.live_bytes =
                    d.h.value
                        .live_bytes
                        .checked_sub(v.value.size)
                        .ok_or(Error::Conflict)?;
                d.ops.push(delete(t_key, entry.rev));
                d.ops.push(delete(message(q, g, v.value.id), v.rev));
            }
            d.finish(self).await
        })
        .await
    }

    pub(crate) async fn send_batch(
        &self,
        q: &Queue,
        initial_guard: Version<Guard>,
        entries: &[Value],
        validated_sizes: &[Result<usize>],
        sender: &str,
    ) -> Vec<Result<Value>> {
        if q.fifo() || entries.len() <= 1 {
            let mut out = Vec::with_capacity(entries.len());
            let mut seed = Some(initial_guard);
            for entry in entries {
                out.push(self.send_with_guard(q, seed.take(), entry, sender).await);
            }
            return out;
        }
        let g = initial_guard.value.generation;
        if g != q.generation {
            return vec![Err(Error::ServiceUnavailable); entries.len()];
        }
        let max_size = initial_guard.value.spec.maximum;
        let mut results: Vec<Option<Result<Value>>> = vec![None; entries.len()];
        let mut valid = Vec::with_capacity(entries.len());
        let mut total_bytes = 0u64;
        for (idx, (entry, size_res)) in entries.iter().zip(validated_sizes).enumerate() {
            let size = match *size_res {
                Ok(s) if s <= max_size => s as u64,
                Ok(_) => {
                    results[idx] = Some(Err(Error::InvalidParameterValue));
                    continue;
                }
                Err(e) => {
                    results[idx] = Some(Err(e));
                    continue;
                }
            };
            let delay = match entry
                .get("DelaySeconds")
                .map(|n| {
                    n.as_u64()
                        .filter(|d| *d <= 900)
                        .ok_or(Error::InvalidParameterValue)
                })
                .transpose()
            {
                Ok(d) => d,
                Err(e) => {
                    results[idx] = Some(Err(e));
                    continue;
                }
            };
            total_bytes = total_bytes.saturating_add(size);
            let id = Uuid::new_v4();
            let mut data = entry.clone();
            for name in ["Id", "QueueUrl", "DelaySeconds"] {
                data.as_object_mut().unwrap().remove(name);
            }
            data["SenderId"] = json!(sender);
            let mut response = attributes::sent(entry);
            response["MessageId"] = json!(id);
            valid.push((idx, id, size, delay, data, response));
        }
        if valid.is_empty() {
            return results
                .into_iter()
                .map(|r| r.unwrap_or(Err(Error::InternalFailure)))
                .collect();
        }
        // Check aggregate quota once before appending. If full, fall back to per-entry
        // so any prefix that fits still succeeds.
        let coord = self.coordinator(q.id);
        let epoch_before = coord.commit_epoch.load(Ordering::Acquire);
        let pre_header = match self
            .required::<Header>(q.group.key(super::row(g, b'H')))
            .await
        {
            Ok(header)
                if total_bytes <= self.max_live_bytes.saturating_sub(header.value.live_bytes) =>
            {
                header
            }
            _ => {
                let mut seed = Some(initial_guard);
                for (idx, _, _, _, _, _) in valid {
                    results[idx] = Some(
                        self.send_with_guard(q, seed.take(), &entries[idx], sender)
                            .await,
                    );
                }
                return results
                    .into_iter()
                    .map(|r| r.unwrap_or(Err(Error::InternalFailure)))
                    .collect();
            }
        };
        let started = Instant::now();
        let append_args: Vec<(Uuid, &Value)> = valid
            .iter()
            .map(|(_, id, _, _, data, _)| (*id, data))
            .collect();
        let pointers = match self.log.append_batch(q.stream, q.id, g, &append_args).await {
            Ok(ptrs) => {
                self.stats
                    .appends
                    .fetch_add(ptrs.len() as u64, Ordering::Relaxed);
                ptrs
            }
            Err(err) => {
                self.stats.payload_errors.fetch_add(1, Ordering::Relaxed);
                self.invalidate_stream_cache(q.id, q.stream);
                for (idx, _, _, _, _, _) in valid {
                    results[idx] = Some(Err(err));
                }
                return results
                    .into_iter()
                    .map(|r| r.unwrap_or(Err(Error::InternalFailure)))
                    .collect();
            }
        };
        let send_items: Vec<SendItem> = valid
            .iter()
            .zip(pointers)
            .map(|((idx, id, size, delay, _, _), pointer)| SendItem {
                id: *id,
                pointer,
                sender: sender.into(),
                tenant: entries[*idx]["MessageGroupId"]
                    .as_str()
                    .unwrap_or_default()
                    .into(),
                size: *size,
                delay: *delay,
            })
            .collect();
        match self
            .commit_standard_sends(
                q,
                g,
                started,
                send_items,
                Some(initial_guard),
                Some((epoch_before, pre_header)),
            )
            .await
        {
            Ok(()) => {
                for (idx, _, _, _, _, response) in valid {
                    results[idx] = Some(Ok(response));
                }
            }
            Err(Error::OverLimit) => {
                // Quota tightened concurrently; retry per entry so prefix that fits succeeds.
                for (idx, _, _, _, _, _) in valid {
                    results[idx] = Some(self.send_with_guard(q, None, &entries[idx], sender).await);
                }
            }
            Err(err) => {
                for (idx, _, _, _, _, _) in valid {
                    results[idx] = Some(Err(err));
                }
            }
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or(Err(Error::InternalFailure)))
            .collect()
    }

    pub(crate) async fn delete_batch(
        &self,
        q: &Queue,
        initial_guard: Version<Guard>,
        handles: &[Result<&str>],
    ) -> Vec<Result<Value>> {
        if q.fifo() || handles.len() <= 1 {
            let mut out = Vec::with_capacity(handles.len());
            let mut seed = Some(initial_guard);
            for handle in handles {
                let res = match handle {
                    Ok(h) => self
                        .ack_with_guard(q, seed.take(), h, None)
                        .await
                        .map(|()| Value::Null),
                    Err(e) => Err(*e),
                };
                out.push(res);
            }
            return out;
        }
        let mut results: Vec<Option<Result<Value>>> = vec![None; handles.len()];
        let mut valid_idx = Vec::with_capacity(handles.len());
        let mut receipts = Vec::with_capacity(handles.len());
        for (idx, handle) in handles.iter().enumerate() {
            match handle {
                Ok(h) => match self
                    .tokens
                    .receipt
                    .verify::<Receipt>(&q.group.partition.key, h)
                {
                    Some(r) => {
                        valid_idx.push(idx);
                        receipts.push(r);
                    }
                    None => results[idx] = Some(Err(Error::ReceiptHandleIsInvalid)),
                },
                Err(e) => results[idx] = Some(Err(*e)),
            }
        }
        if !receipts.is_empty() {
            let outcome = self
                .commit_standard_deletes(q, receipts, Some(initial_guard))
                .await;
            for idx in valid_idx {
                results[idx] = Some(outcome.map(|()| Value::Null));
            }
        }
        results
            .into_iter()
            .map(|r| r.unwrap_or(Err(Error::InternalFailure)))
            .collect()
    }
}

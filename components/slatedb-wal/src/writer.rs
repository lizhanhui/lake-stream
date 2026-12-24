use super::{LakeWal, Result, codec, invalid, unavailable};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use slatedb::{
    RowEntry,
    wal::{
        WalError, WalEvent, WalFlushResult, WalObserver, WalStatus, WalStatusListener, WalWriter,
    },
};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};

struct State {
    reserved: u64,
    status: WalStatus,
    listeners: Vec<WalStatusListener>,
}
#[derive(Clone)]
struct Observer(Arc<Mutex<State>>);
impl WalObserver for Observer {
    fn status(&self) -> std::result::Result<WalStatus, WalStatus> {
        let s = self.0.lock().status.clone();
        if s.closed_reason.is_some() {
            Err(s)
        } else {
            Ok(s)
        }
    }
    fn subscribe(&self, listener: WalStatusListener) -> Result<()> {
        let mut state = self.0.lock();
        if let Some(e) = &state.status.closed_reason {
            return Err(e.clone());
        }
        state.listeners.push(listener);
        Ok(())
    }
}
struct Item {
    id: u64,
    seq: u64,
    bytes: Bytes,
    _permit: OwnedSemaphorePermit,
}

pub(crate) struct Writer {
    observer: Observer,
    tx: Option<mpsc::Sender<Item>>,
    progress: watch::Receiver<WalStatus>,
    bytes: Arc<Semaphore>,
    generation: u128,
    writer_epoch: u64,
    last_seq: u64,
}
impl Writer {
    pub(crate) fn new(
        wal: LakeWal,
        writer_epoch: u64,
        producer_epoch: i16,
        fence: u64,
        seq: u64,
    ) -> Self {
        let status = WalStatus {
            closed_reason: None,
            estimated_bytes: 0,
            last_flushed_wal_id: fence,
            last_flushed_seq: None,
            buffered_wal_entries_count: 0,
        };
        let (notify, progress) = watch::channel(status.clone());
        let observer = Observer(Arc::new(Mutex::new(State {
            status,
            reserved: fence,
            listeners: vec![],
        })));
        let (tx, mut rx) = mpsc::channel(4096);
        let generation = wal.config.generation;
        let events = observer.clone();
        tokio::spawn(async move {
            let result = drain(wal, writer_epoch, producer_epoch, &mut rx, &events, &notify).await;
            let reason = result.err().unwrap_or(WalError::Closed);
            // Publish before waking senders blocked on slots or byte permits.
            publish(&events, &notify, |s| s.closed_reason = Some(reason));
            drop(rx);
        });
        Self {
            observer,
            tx: Some(tx),
            progress,
            bytes: Arc::new(Semaphore::new(16 << 20)),
            generation,
            writer_epoch,
            last_seq: seq,
        }
    }
}
fn publish(
    events: &Observer,
    notify: &watch::Sender<WalStatus>,
    update: impl FnOnce(&mut WalStatus),
) {
    let (status, listeners) = {
        let mut state = events.0.lock();
        update(&mut state.status);
        (state.status.clone(), state.listeners.clone())
    };
    let event = if status.closed_reason.is_some() {
        WalEvent::WalClosed(status.clone())
    } else {
        WalEvent::WalFlushed(status.clone())
    };
    for cb in listeners {
        cb(event.clone());
    }
    notify.send_replace(status);
}

fn is_sequence_rejection(result: &Result<u64>) -> bool {
    use common::errors::StorageError;
    matches!(result, Err(WalError::Unavailable(e)) if matches!(
        e.downcast_ref::<StorageError>(), Some(StorageError::OutOfOrderSequence { .. })
    ))
}

async fn drain(
    wal: LakeWal,
    writer_epoch: u64,
    epoch: i16,
    rx: &mut mpsc::Receiver<Item>,
    events: &Observer,
    notify: &watch::Sender<WalStatus>,
) -> Result<()> {
    use common::producer_state::NUM_BATCHES_TO_RETAIN as WINDOW;
    use futures_util::{StreamExt, stream::FuturesOrdered};
    use tokio::sync::oneshot;

    // Gate all new appends and keepalives until writer AND compactor claims are verified.
    if let Some(mut gate) = wal.write_gate.clone() {
        while !*gate.borrow_and_update() {
            if gate.changed().await.is_err() {
                return Err(WalError::Closed);
            }
        }
    }

    let mut requests = FuturesOrdered::new();
    let mut gate: Option<oneshot::Receiver<()>> = None;
    let mut sequence = 1i32;
    let mut outstanding = 0;
    let mut pending = None;
    let mut closed = false;
    let mut blocked = false;
    let log = &wal.log;
    loop {
        if closed && requests.is_empty() {
            return Ok(());
        }
        let can_send = !closed
            && !blocked
            && gate.is_none()
            && requests.len() < wal.config.max_in_flight
            && outstanding < WINDOW;
        let first = tokio::select! {
            biased;
            // Only ordered completions return retry credits. A later ACK must
            // neither advance durability nor evict an unresolved earlier entry.
            Some(completion) = requests.next(), if !requests.is_empty() => {
                let (group, size, base, result): (Vec<Item>, usize, i32, Result<u64>) = completion;
                // Independent client retries can reorder after reconnect. At
                // retirement every predecessor is known durable, so retry one
                // explicit sequence rejection with exactly the original identity.
                if wal.config.max_in_flight > 1 && is_sequence_rejection(&result) {
                    // Drain any remaining requests from the same disrupted
                    // pipeline before issuing new RPCs ahead of them.
                    blocked = true;
                    let frames = group.iter().map(|i| i.bytes.clone()).collect();
                    log.append(group[0].id, epoch, base, frames, None).await?;
                } else {
                    result?;
                }
                outstanding -= group.len();
                let last = group.last().unwrap();
                publish(events, notify, |s| {
                    s.last_flushed_wal_id = last.id;
                    s.last_flushed_seq = Some(last.seq);
                    s.estimated_bytes -= size;
                    s.buffered_wal_entries_count -= group.len();
                });
                if requests.is_empty() {
                    gate = None;
                    blocked = false;
                }
                continue;
            }
            sent = async { gate.as_mut().unwrap().await }, if gate.is_some() => {
                // A successful late enqueue cannot cancel a retry drain.
                // Only retirement of the last outstanding RPC clears it.
                blocked |= sent.is_err();
                gate = None;
                continue;
            }
            item = async {
                match pending.take() {
                    Some(item) => Some(item),
                    None => rx.recv().await,
                }
            }, if can_send => {
                let Some(item) = item else {
                    closed = true;
                    continue;
                };
                item
            }
            // No pending group or in-flight RPC; a ready user write or close wins.
            _ = tokio::time::sleep(wal.config.producer_keepalive), if requests.is_empty() => {
                let (id, next) = {
                    let mut state = events.0.lock();
                    // Admission may have raced the timer after rx.recv() was polled.
                    if rx.is_closed() || state.reserved != state.status.last_flushed_wal_id {
                        continue;
                    }
                    let id = state
                        .reserved
                        .checked_add(1)
                        .ok_or_else(|| invalid("WAL exhausted"))?;
                    let next = sequence
                        .checked_add(1)
                        .ok_or_else(|| invalid("producer sequence exhausted; reopen writer"))?;
                    state.reserved = id;
                    (id, next)
                };
                let empty = codec::fence(wal.config.generation, writer_epoch);
                log.append(id, epoch, sequence, vec![empty], None).await?;
                sequence = next;
                publish(events, notify, |s| s.last_flushed_wal_id = id);
                continue;
            }
        };
        let mut size = first.bytes.len();
        let mut group = vec![first];
        while outstanding + group.len() < WINDOW {
            let Ok(next) = rx.try_recv() else { break };
            if size + next.bytes.len() > codec::MAX_FRAME {
                pending = Some(next);
                break;
            }
            size += next.bytes.len();
            group.push(next);
        }
        let base = sequence;
        sequence = sequence
            .checked_add(group.len() as i32)
            .ok_or_else(|| invalid("producer sequence exhausted; reopen writer"))?;
        outstanding += group.len();
        let signal = if wal.config.max_in_flight > 1 {
            let (tx, rx) = oneshot::channel();
            gate = Some(rx);
            Some(tx)
        } else {
            None
        };
        requests.push_back(async move {
            let frames = group.iter().map(|i| i.bytes.clone()).collect();
            let result = log.append(group[0].id, epoch, base, frames, signal).await;
            (group, size, base, result)
        });
    }
}

#[async_trait]
impl WalWriter for Writer {
    async fn append(&mut self, rows: &[RowEntry]) -> Result<()> {
        // A keepalive can reserve a position while we wait for queue capacity.
        let predicted = self
            .observer
            .0
            .lock()
            .reserved
            .checked_add(1)
            .ok_or_else(|| invalid("WAL exhausted"))?;
        let mut bytes = codec::encode(self.generation, self.writer_epoch, predicted, rows)?;
        let seq = rows[0].seq;
        if seq <= self.last_seq {
            return Err(invalid("non-increasing batch sequence"));
        }
        let permit = self
            .bytes
            .clone()
            .acquire_many_owned(bytes.len() as u32)
            .await
            .map_err(unavailable)?;
        let tx = self.tx.as_ref().ok_or(WalError::Closed)?;
        let slot = tx.reserve().await.map_err(|_| {
            self.observer
                .0
                .lock()
                .status
                .closed_reason
                .clone()
                .unwrap_or(WalError::Closed)
        })?;
        let mut state = self.observer.0.lock();
        if let Some(e) = &state.status.closed_reason {
            return Err(e.clone());
        }
        let id = state
            .reserved
            .checked_add(1)
            .ok_or_else(|| invalid("WAL exhausted"))?;
        if id != predicted {
            bytes = codec::encode(self.generation, self.writer_epoch, id, rows)?;
        }
        state.status.estimated_bytes += bytes.len();
        state.status.buffered_wal_entries_count += 1;
        state.reserved = id;
        self.last_seq = seq;
        slot.send(Item {
            id,
            seq,
            bytes,
            _permit: permit,
        });
        Ok(())
    }
    async fn flush(&mut self) -> Result<WalFlushResult> {
        let wal_id = {
            let state = self.observer.0.lock();
            if let Some(reason) = &state.status.closed_reason {
                return Err(reason.clone());
            }
            state.reserved
        };
        let mut progress = self.progress.clone();
        let completion = Box::pin(async move {
            loop {
                let state = progress.borrow_and_update().clone();
                if state.last_flushed_wal_id >= wal_id {
                    return Ok(());
                }
                if let Some(reason) = state.closed_reason {
                    return Err(reason);
                }
                progress.changed().await.map_err(unavailable)?;
            }
        });
        Ok(WalFlushResult { wal_id, completion })
    }
    fn observer(&self) -> Box<dyn WalObserver> {
        Box::new(self.observer.clone())
    }
    fn status(&self) -> std::result::Result<WalStatus, WalStatus> {
        self.observer.status()
    }
    async fn close(&mut self) -> Result<()> {
        self.tx.take();
        loop {
            if let Some(e) = self.progress.borrow_and_update().closed_reason.clone() {
                return if matches!(e, WalError::Closed) {
                    Ok(())
                } else {
                    Err(e)
                };
            }
            self.progress.changed().await.map_err(unavailable)?;
        }
    }
}

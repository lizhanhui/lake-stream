use std::sync::atomic::Ordering;

use partition_client::Key;
use uuid::Uuid;

use super::{
    Decision, Guard, Header, Message, Queue, State, Store, Version, delete, item_id, message,
    position, row,
};
use crate::{Error, Result};

impl Store {
    pub(super) async fn scan_with_floor(
        &self,
        q: &Queue,
        g: u64,
        tag: u8,
        items: usize,
        expect_non_empty: bool,
    ) -> Result<Vec<(Key, partition_client::Record)>> {
        let coord = self.coordinator(q.id);
        let prefix = row(g, tag);
        let floor = coord.floors.lock().unwrap().get_tag(g, tag);
        let mut rows = if floor > 0 {
            let start = [prefix.as_slice(), &floor.to_be_bytes()].concat();
            self.rows_from(&q.group, &prefix, Some(&start), items)
                .await?
        } else {
            self.rows(&q.group, &prefix, None, items).await?
        };
        if rows.is_empty() && floor > 0 && expect_non_empty {
            coord.floors.lock().unwrap().reset_tag(g, tag);
            rows = self.rows(&q.group, &prefix, None, items).await?;
        }
        Ok(rows)
    }

    /// Check `T`, `D`, and `V` timer heads concurrently (up to `max_timers` rows per scan),
    /// skipping empty indices based on `h` and seeking past deleted SlateDB tombstones via
    /// monotonic per-queue scan floors. When `prefetch_turns` is `Some(max)`, also overlaps
    /// the Standard `P` scan into the same network round-trip.
    pub(super) async fn check_timers_and_prefetch_turns(
        &self,
        q: &Queue,
        guard: &Version<Guard>,
        h: &Header,
        max_timers: usize,
        prefetch_turns: Option<usize>,
    ) -> Result<(
        Option<(u8, Vec<(Key, u64, u64)>)>,
        Option<Vec<(Key, partition_client::Record)>>,
    )> {
        let g = guard.value.generation;
        let now = self.now()?;
        let scan_n = if q.fifo() { 1 } else { max_timers.clamp(1, 32) };
        let need_t = h.ready + h.delayed + h.leased > 0;
        let need_d = h.delayed > 0;
        let need_v = h.leased > 0;
        let t_fut = async {
            if need_t {
                self.scan_with_floor(q, g, b'T', scan_n, true).await
            } else {
                Ok(Vec::new())
            }
        };
        let d_fut = async {
            if need_d {
                self.scan_with_floor(q, g, b'D', scan_n, true).await
            } else {
                Ok(Vec::new())
            }
        };
        let v_fut = async {
            if need_v {
                self.scan_with_floor(q, g, b'V', scan_n, true).await
            } else {
                Ok(Vec::new())
            }
        };
        let p_fut = async {
            if let Some(max) = prefetch_turns {
                Ok(Some(
                    self.scan_with_floor(q, g, b'P', max, h.ready > 0).await?,
                ))
            } else {
                Ok(None)
            }
        };
        let (t_rows, d_rows, v_rows, turns) = tokio::try_join!(t_fut, d_fut, v_fut, p_fut)?;

        // Update monotonic tombstone-skipping scan floors safely bounded by clock sync margin.
        let coord = self.coordinator(q.id);
        {
            let mut floors = coord.floors.lock().unwrap();
            let safe_now = now.saturating_sub(1_000);
            for (tag, needed, rows) in [
                (b'T', need_t, &t_rows),
                (b'D', need_d, &d_rows),
                (b'V', need_v, &v_rows),
            ] {
                if !needed {
                    floors.advance_tag(g, tag, safe_now);
                    continue;
                }
                let p_len = row(g, tag).len();
                if let Some((first_key, _)) = rows.first()
                    && let Some(bytes) = first_key.row.get(p_len..p_len + 8)
                    && let Ok(arr) = <[u8; 8]>::try_from(bytes)
                {
                    let first_ts = u64::from_be_bytes(arr);
                    floors.advance_tag(g, tag, first_ts.min(safe_now));
                } else {
                    floors.advance_tag(g, tag, safe_now);
                }
            }
            if let Some(p_rows) = &turns
                && let Some((first_key, _)) = p_rows.first()
            {
                let p_len = row(g, b'P').len();
                if let Some(bytes) = first_key.row.get(p_len..p_len + 8)
                    && let Ok(arr) = <[u8; 8]>::try_from(bytes)
                {
                    let first_turn = u64::from_be_bytes(arr);
                    floors.advance_tag(g, b'P', first_turn.saturating_sub(65));
                }
            }
        }

        for (tag, rows) in [(b'T', t_rows), (b'D', d_rows), (b'V', v_rows)] {
            if rows.is_empty() {
                continue;
            }
            let p_len = row(g, tag).len();
            let cutoff = if tag == b'T' {
                guard.value.cutoff(now)
            } else {
                now.saturating_sub(500)
            };
            let mut due_items = Vec::new();
            for (key, rec) in rows {
                let due = key
                    .row
                    .get(p_len..p_len + 8)
                    .ok_or(Error::ServiceUnavailable)?;
                let due = u64::from_be_bytes(due.try_into().unwrap());
                if due > cutoff {
                    break;
                }
                due_items.push((key, rec.revision, cutoff - due));
            }
            if !due_items.is_empty() {
                return Ok((Some((tag, due_items)), None));
            }
        }
        Ok((None, turns))
    }

    /// Execute a batch of due timers for one tag (`T`, `D`, or `V`) in a single atomic
    /// `Decision` commit (up to 32 Standard timers per WAL write, or 1 for FIFO / outbox).
    pub(super) async fn execute_due_timers(
        &self,
        q: &Queue,
        guard: &Version<Guard>,
        h: Version<Header>,
        tag: u8,
        due_items: Vec<(Key, u64, u64)>,
    ) -> Result<usize> {
        let g = guard.value.generation;
        let now = self.now()?;
        let cutoff = guard.value.cutoff(now);
        let ids: Vec<Uuid> = due_items
            .iter()
            .map(|(k, _, _)| item_id(&k.row))
            .collect::<Result<Vec<_>>>()?;
        let msg_records = self
            .get_many::<Message>(ids.iter().map(|id| message(q, g, *id)))
            .await?;

        let mut d = Decision::from_header(q, guard, h);
        let mut applied = 0usize;
        let mut last_lag = 0u64;
        let mut resume_outbox_id = None;
        for (((key, row_rev, lag), id), rec) in due_items.into_iter().zip(ids).zip(msg_records) {
            let mut v = rec.ok_or(Error::Conflict)?;
            let m = &mut v.value;
            if m.id != id || (tag != b'T' && position(g, m) != key.row) {
                return Err(Error::Conflict);
            }
            if let State::Moving(outbox_id) = m.state {
                resume_outbox_id = Some(outbox_id);
                break;
            }
            if m.sent <= cutoff {
                if tag == b'T' {
                    d.remove(m, v.rev)?;
                    if let Some(fifo) = &m.fifo {
                        d.forget_member(m, fifo.sequence, v.rev);
                    }
                    d.h.value.live_bytes =
                        d.h.value
                            .live_bytes
                            .checked_sub(m.size)
                            .ok_or(Error::Conflict)?;
                    d.ops.push(delete(key, row_rev));
                    d.ops.push(delete(message(q, g, m.id), v.rev));
                } else {
                    self.erase(&mut d, m, v.rev).await?;
                }
            } else if tag != b'T' {
                d.remove(m, v.rev)?;
                m.state = State::Ready(d.h.value.next());
                d.insert(m, Some(v.rev))?;
            } else {
                return Err(Error::ServiceUnavailable);
            }
            applied += 1;
            last_lag = lag;
            if q.fifo() {
                break;
            }
        }
        if applied > 0 {
            d.finish(self).await?;
            self.coordinator(q.id).note_commit();
            self.stats
                .timers
                .fetch_add(applied as u64, Ordering::Relaxed);
            self.stats.timer_lag_ms.store(last_lag, Ordering::Relaxed);
            return Ok(applied);
        }
        if let Some(outbox_id) = resume_outbox_id {
            self.resume_outbox(q, outbox_id).await?;
            return Ok(1);
        }
        Ok(0)
    }

    pub(in crate::queue) async fn drain(&self, q: &Queue, limit: usize) -> Result<()> {
        let mut remaining = limit;
        while remaining > 0 {
            let guard = self.guard(q).await?;
            let g = guard.value.generation;
            let h = self.required::<Header>(q.group.key(row(g, b'H'))).await?;
            let (due, _) = self
                .check_timers_and_prefetch_turns(q, &guard, &h.value, remaining, None)
                .await?;
            let Some((tag, due_items)) = due else {
                return Ok(());
            };
            let done = self
                .execute_due_timers(q, &guard, h, tag, due_items)
                .await?;
            if done == 0 {
                return Ok(());
            }
            remaining = remaining.saturating_sub(done);
        }
        Ok(())
    }
}

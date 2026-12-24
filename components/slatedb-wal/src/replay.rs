use super::{LakeWal, Result, codec, invalid};
use async_trait::async_trait;
use common::types::StreamRecord;
use slatedb::wal::{WalError, WalFileRange, WalGc, WalIterator, WalReader, WalRows};
use std::{collections::VecDeque, ops::Bound, time::Duration};

const TAIL_POLL_INTERVAL: Duration = Duration::from_millis(20);
const IDLE_ROUTE_REFRESH_POLLS: u32 = 50;

pub(crate) struct Cursor {
    wal: LakeWal,
    next: u64,
    end: Option<u64>,
    max_epoch: u64,
    epoch: u64,
    seq: u64,
    page: VecDeque<StreamRecord>,
    primary: Option<String>,
    idle_polls: u32,
}
impl Cursor {
    pub(crate) fn new(wal: LakeWal, next: u64, end: Option<u64>, max_epoch: u64) -> Self {
        Self {
            wal,
            next,
            end,
            max_epoch,
            epoch: 0,
            seq: 0,
            page: VecDeque::new(),
            primary: None,
            idle_polls: 0,
        }
    }
}
#[async_trait]
impl WalIterator for Cursor {
    async fn next(&mut self) -> Result<Option<WalRows>> {
        if self.end.is_some_and(|e| self.next >= e) {
            return Ok(None);
        }
        while self.page.is_empty() {
            let high = match self.end {
                Some(e) => e,
                None => self.wal.log.poll_tail(&mut self.primary).await?,
            };
            if self.next >= high {
                self.idle_polls += 1;
                if self.idle_polls >= IDLE_ROUTE_REFRESH_POLLS {
                    // Periodically drop the cached route so an asymmetrically
                    // partitioned old primary cannot stall a live tailer.
                    self.primary = None;
                    self.idle_polls = 0;
                }
                tokio::time::sleep(TAIL_POLL_INTERVAL).await;
                continue;
            }
            self.idle_polls = 0;
            let count = (high - self.next).min(128) as u32;
            let page = self.wal.log.page(self.next, count).await?;
            if page.is_empty() {
                return Err(WalError::WalTruncated(self.next));
            }
            if page.len() > count as usize {
                return Err(invalid("oversized replay page"));
            }
            self.page = page.into();
        }
        let r = self.page.front().unwrap();
        if r.offset.0 != self.next || r.offset_span != 1 {
            return Err(invalid("gap or invalid offset span"));
        }
        let f = codec::decode(r.payload.clone(), self.wal.config.generation, self.next)?;
        if f.epoch > self.max_epoch || f.epoch < self.epoch || (f.seq != 0 && f.seq <= self.seq) {
            return Err(invalid("out of order WAL"));
        }
        self.epoch = f.epoch;
        self.seq = self.seq.max(f.seq);
        let id = self.next;
        self.next = id
            .checked_add(1)
            .ok_or_else(|| invalid("WAL ID overflow"))?;
        self.page.pop_front();
        Ok(Some(WalRows {
            rows: f.rows,
            last_consumed_wal_file_id: id,
        }))
    }
}
fn after(id: u64) -> Result<u64> {
    id.checked_add(1)
        .ok_or_else(|| invalid("WAL range overflow"))
}
#[async_trait]
impl WalReader for LakeWal {
    async fn iterator(&self, range: WalFileRange) -> Result<Box<dyn WalIterator>> {
        let first = match range.0 {
            Bound::Included(n) => n,
            Bound::Excluded(n) => after(n)?,
            Bound::Unbounded => return Err(invalid("missing lower bound")),
        };
        let end = match range.1 {
            Bound::Included(n) => Some(after(n)?),
            Bound::Excluded(n) => Some(n),
            Bound::Unbounded => None,
        };
        if first == 0 {
            return Err(invalid("offset zero is reserved"));
        }
        if first < self.log.trim_offset().await? {
            return Err(WalError::WalTruncated(first));
        }
        if let Some(stop) = end
            && stop > first
            && stop > self.log.tail().await?
        {
            return Err(WalError::WalTruncated(first));
        }
        Ok(Box::new(Cursor::new(self.clone(), first, end, u64::MAX)))
    }
    async fn last_wal_file_id(&self, floor: u64) -> Result<u64> {
        let high = self.log.tail().await?;
        if high <= floor {
            return Err(WalError::WalTruncated(high));
        }
        Ok(high - 1)
    }
}

/// Highest prefix that is not pinned by any manifest, capped at a known
/// boundary. Advisory only: age and concurrent pins also constrain reclamation.
pub fn unreferenced_through(ranges: &[WalFileRange], limit: u64) -> u64 {
    ranges.iter().fold(limit, |n, r| {
        n.min(match r.0 {
            Bound::Included(i) => i.saturating_sub(1),
            Bound::Excluded(i) => i,
            Bound::Unbounded => 0,
        })
    })
}
#[async_trait]
impl WalGc for LakeWal {
    async fn collect(
        &self,
        ranges: Vec<WalFileRange>,
        _min_age: Duration,
        _dry_run: bool,
    ) -> Result<()> {
        // Verify that StreamManager's age-based retention has not pruned any WAL range still
        // required by the active manifest or checkpoints.
        let trim = self.verify().await?;
        let high = self.log.tail().await?;
        for range in ranges {
            let lower = match range.0 {
                Bound::Included(x) => x,
                Bound::Excluded(x) => x.saturating_add(1),
                Bound::Unbounded => 0,
            };
            if lower < trim {
                return Err(WalError::WalTruncated(lower));
            }
            let required = match range.1 {
                Bound::Included(x) => x,
                Bound::Excluded(x) => x.saturating_sub(1),
                // The latest manifest protects the compaction boundary even
                // when its successor does not exist yet.
                Bound::Unbounded => lower,
            };
            if required >= high {
                return Err(WalError::WalTruncated(high));
            }
        }
        Ok(())
    }
}

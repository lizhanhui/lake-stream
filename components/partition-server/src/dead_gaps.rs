//! Linearizable in-memory index of provably-empty SlateDB key intervals (`[start, end)`).
//!
//! Delete-heavy ordered queues (SQS `T/D/V/P/R`, MQTT `NS_INDEX` wake/expiry queues,
//! `NS_SESSION` generation purges, `NS_WILL` audits) accumulate large prefixes of
//! deleted tombstones inside SlateDB's memtable skiplist before L0 flush/compaction.
//! Without skipping, every prefix scan walks O(N_tombstones) deleted entries.
//!
//! `DeadGapIndex` eliminates that amplification universally at the `PartitionStore`
//! layer for all KV protocols:
//! - `scan_at` fast-forwards `start` past any recorded `[gap_start, gap_end)` and
//!   records newly observed empty spans `[scan_start, first_key)` (or `[scan_start, end)`
//!   on EOF) only when no `Put` wave started or ran concurrently.
//! - `run_group_commit_loop` punches out every `Put` key BEFORE submitting the
//!   `WriteBatch` to SlateDB and keeps `in_flight_puts > 0` until `await_durable()`
//!   finishes, preventing any scan from skipping or caching over an active or
//!   committed `Put`.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;

const MAX_GAPS: usize = 1024;
const NO_RECORD_SEQ: u64 = u64::MAX;

#[derive(Default)]
struct State {
    seq: u64,
    in_flight_puts: u32,
    /// Disjoint, coalesced, non-empty intervals `[start, end)` (`start < end`).
    gaps: BTreeMap<Bytes, Bytes>,
}

/// Per-range bounded index of empty encoded-key intervals in a [`crate::PartitionStore`].
#[derive(Default)]
pub(crate) struct DeadGapIndex {
    inner: Mutex<State>,
}

pub(crate) struct OwnedWriteGapGuard {
    index: Option<Arc<DeadGapIndex>>,
}

impl Drop for OwnedWriteGapGuard {
    fn drop(&mut self) {
        if let Some(index) = self.index.take() {
            let mut state = index.inner.lock().unwrap();
            state.in_flight_puts = state.in_flight_puts.saturating_sub(1);
            bump_seq(&mut state.seq);
        }
    }
}

pub(crate) struct WriteGapGuard<'a> {
    index: Option<&'a DeadGapIndex>,
}

impl Drop for WriteGapGuard<'_> {
    fn drop(&mut self) {
        if let Some(index) = self.index.take() {
            let mut state = index.inner.lock().unwrap();
            state.in_flight_puts = state.in_flight_puts.saturating_sub(1);
            bump_seq(&mut state.seq);
        }
    }
}

fn bump_seq(seq: &mut u64) {
    *seq = seq.wrapping_add(1);
    if *seq == NO_RECORD_SEQ {
        *seq = 0;
    }
}

impl DeadGapIndex {
    /// Snapshot the current write sequence and fast-forward `start` past any
    /// provably-empty interval containing it (clamped to `end`).
    pub(crate) fn snapshot_and_advance(&self, start: Bytes, end: &Bytes) -> (u64, Bytes) {
        let state = self.inner.lock().unwrap();
        let seq = if state.in_flight_puts > 0 {
            NO_RECORD_SEQ
        } else {
            state.seq
        };
        let advanced = match state.gaps.range(..=start.clone()).next_back() {
            Some((_, gap_end)) if gap_end > &start => {
                if gap_end < end {
                    gap_end.clone()
                } else {
                    end.clone()
                }
            }
            _ => start,
        };
        (seq, advanced)
    }

    /// Record `[start, end)` as containing zero SlateDB records, provided no `Put`
    /// wave was in flight or started since `seq_before`.
    pub(crate) fn record(&self, seq_before: u64, start: Bytes, end: Bytes) {
        if seq_before == NO_RECORD_SEQ || start >= end {
            return;
        }
        let mut state = self.inner.lock().unwrap();
        if state.in_flight_puts > 0 || state.seq != seq_before {
            return;
        }

        let mut merged_start = start;
        let mut merged_end = end;

        // Merge with an immediately preceding overlapping/adjacent interval.
        if let Some((prev_start, prev_end)) = state
            .gaps
            .range(..=merged_start.clone())
            .next_back()
            .map(|(k, v)| (k.clone(), v.clone()))
            && prev_end >= merged_start
        {
            state.gaps.remove(&prev_start);
            merged_start = prev_start;
            if prev_end > merged_end {
                merged_end = prev_end;
            }
        }

        // Absorb any following overlapping/adjacent intervals.
        let to_absorb: Vec<(Bytes, Bytes)> = state
            .gaps
            .range(merged_start.clone()..=merged_end.clone())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (k, v) in to_absorb {
            state.gaps.remove(&k);
            if v > merged_end {
                merged_end = v;
            }
        }

        if state.gaps.len() >= MAX_GAPS
            && let Some(first_key) = state.gaps.keys().next().cloned()
        {
            state.gaps.remove(&first_key);
        }
        state.gaps.insert(merged_start, merged_end);
    }

    /// Owned variant of [`Self::begin_write`] that can move into a pipelined
    /// durability-reaper wave and drop only after `await_durable()` completes.
    pub(crate) fn begin_write_owned(self: &Arc<Self>, put_keys: &[Bytes]) -> OwnedWriteGapGuard {
        let guard = self.begin_write(put_keys);
        let active = guard.index.is_some();
        std::mem::forget(guard);
        OwnedWriteGapGuard {
            index: active.then(|| Arc::clone(self)),
        }
    }

    /// Punch every `Put` key out of recorded dead gaps BEFORE submitting a wave to
    /// SlateDB, and hold `in_flight_puts > 0` until the returned guard drops after
    /// `await_durable()`. Pure-delete waves (`put_keys.is_empty()`) are a no-op.
    pub(crate) fn begin_write(&self, put_keys: &[Bytes]) -> WriteGapGuard<'_> {
        if put_keys.is_empty() {
            return WriteGapGuard { index: None };
        }
        let mut state = self.inner.lock().unwrap();
        state.in_flight_puts = state.in_flight_puts.saturating_add(1);
        bump_seq(&mut state.seq);
        if !state.gaps.is_empty() {
            for key in put_keys {
                if let Some((gap_start, gap_end)) = state
                    .gaps
                    .range(..=key.clone())
                    .next_back()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    && *key < gap_end
                {
                    state.gaps.remove(&gap_start);
                    if gap_start < *key {
                        state.gaps.insert(gap_start, key.clone());
                    }
                }
            }
        }
        WriteGapGuard { index: Some(self) }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use object_store::memory::InMemory;
    use partition_api::{
        Key, Mutation, PageLimit, Partition, PartitionId, PartitionKey, Query, RangePartition,
        Scan, TableId,
    };
    use slatedb_wal::slatedb::{Db, config::Settings};
    use uuid::Uuid;

    use super::DeadGapIndex;
    use crate::PartitionStore;

    #[test]
    fn coalesces_adjacent_gaps_and_punches_out_puts() {
        let idx = DeadGapIndex::default();
        let (s0, a0) =
            idx.snapshot_and_advance(Bytes::from_static(b"a"), &Bytes::from_static(b"z"));
        assert_eq!(a0, Bytes::from_static(b"a"));
        idx.record(s0, Bytes::from_static(b"a"), Bytes::from_static(b"d"));

        let (s1, a1) =
            idx.snapshot_and_advance(Bytes::from_static(b"a"), &Bytes::from_static(b"z"));
        assert_eq!(a1, Bytes::from_static(b"d"));
        idx.record(s1, Bytes::from_static(b"d"), Bytes::from_static(b"m"));

        // [a, d) + [d, m) coalesced into [a, m).
        let (_, a2) = idx.snapshot_and_advance(Bytes::from_static(b"b"), &Bytes::from_static(b"z"));
        assert_eq!(a2, Bytes::from_static(b"m"));

        // Put at "g" truncates [a, m) -> [a, g) and blocks recording while in flight.
        {
            let _guard = idx.begin_write(&[Bytes::from_static(b"g")]);
            let (s_inflight, a_g) =
                idx.snapshot_and_advance(Bytes::from_static(b"g"), &Bytes::from_static(b"z"));
            assert_eq!(a_g, Bytes::from_static(b"g"));
            idx.record(
                s_inflight,
                Bytes::from_static(b"g"),
                Bytes::from_static(b"z"),
            );
        }

        // Prefix [a, g) is still fast-forwarded, while "g" itself is never skipped.
        let (_, a_b) =
            idx.snapshot_and_advance(Bytes::from_static(b"b"), &Bytes::from_static(b"z"));
        assert_eq!(a_b, Bytes::from_static(b"g"));
        let (_, a_g) =
            idx.snapshot_and_advance(Bytes::from_static(b"g"), &Bytes::from_static(b"z"));
        assert_eq!(a_g, Bytes::from_static(b"g"));
    }

    #[test]
    fn stale_scan_cannot_record_over_concurrent_put() {
        let idx = DeadGapIndex::default();
        let (s0, _) = idx.snapshot_and_advance(Bytes::from_static(b"a"), &Bytes::from_static(b"z"));
        // Concurrent Put starts and finishes before scan records.
        {
            let _guard = idx.begin_write(&[Bytes::from_static(b"c")]);
        }
        idx.record(s0, Bytes::from_static(b"a"), Bytes::from_static(b"z"));
        let (_, adv) =
            idx.snapshot_and_advance(Bytes::from_static(b"a"), &Bytes::from_static(b"z"));
        assert_eq!(adv, Bytes::from_static(b"a"));
    }

    #[tokio::test]
    async fn partition_store_skips_deleted_tombstones_and_sees_reinserted_keys() {
        let settings = Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        };
        let db = Db::builder("dead-gap-test", Arc::new(InMemory::new()))
            .with_settings(settings)
            .build()
            .await
            .unwrap();
        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(7),
            lower: None,
            upper: None,
        };
        let store = PartitionStore::from_db(db, range).await.unwrap();

        // 1. Test Scan::RowRange over 10,000 deleted sequential rows (SQS T/D/V/R & MQTT NS_SESSION).
        let group = PartitionKey::new(4, "client-purge");
        let mk_row = |n: u64| Key {
            table: TableId(7),
            partition: group.clone(),
            row: Bytes::from(format!("g{:016x}", n)),
        };
        for chunk_start in (0..10_000u64).step_by(200) {
            let puts: Vec<Mutation> = (chunk_start..chunk_start + 200)
                .map(|n| Mutation::put(mk_row(n), Bytes::from_static(b"v")))
                .collect();
            store.write_batch(Uuid::new_v4(), &puts).await.unwrap();
            let dels: Vec<Mutation> = (chunk_start..chunk_start + 200)
                .map(|n| Mutation::delete(mk_row(n)))
                .collect();
            store.write_batch(Uuid::new_v4(), &dels).await.unwrap();
        }
        let tail: Vec<Mutation> = (10_000..10_003u64)
            .map(|n| Mutation::put(mk_row(n), Bytes::from_static(b"live")))
            .collect();
        store.write_batch(Uuid::new_v4(), &tail).await.unwrap();

        let row_query = Query {
            table: TableId(7),
            scan: Scan::RowRange {
                partition: group.clone(),
                start: Bytes::from_static(b"g"),
                end: Bytes::from_static(b"h"),
            },
        };
        let limit = PageLimit {
            items: 10,
            bytes: 1024 * 1024,
        };

        // First scan discovers [g, g0000...2710) dead gap.
        let p1 = store.scan(row_query.clone(), limit, None).await.unwrap();
        assert_eq!(p1.rows.len(), 3);
        assert_eq!(p1.rows[0].0, mk_row(10_000));

        // Subsequent scans jump directly past all 10,000 tombstones in O(1).
        let t0 = Instant::now();
        for _ in 0..50 {
            let p = store.scan(row_query.clone(), limit, None).await.unwrap();
            assert_eq!(p.rows.len(), 3);
            assert_eq!(p.rows[0].0, mk_row(10_000));
        }
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "50 RowRange scans over 10,000 tombstones took {elapsed:?}"
        );

        // Re-inserting an earlier key inside the dead gap MUST immediately be visible!
        store
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(mk_row(42), Bytes::from_static(b"back"))],
            )
            .await
            .unwrap();
        let p_after = store.scan(row_query, limit, None).await.unwrap();
        assert_eq!(p_after.rows.len(), 4);
        assert_eq!(p_after.rows[0].0, mk_row(42));
        assert_eq!(p_after.rows[1].0, mk_row(10_000));

        // 2. Test Scan::Range across distinct PartitionKeys (MQTT NS_INDEX E/T/P wake queues).
        let mk_idx = |n: u64| Key {
            table: TableId(7),
            partition: PartitionKey::new(6, format!("00E{:016x}", n)),
            row: Bytes::from_static(b"e"),
        };
        for n in 0..200u64 {
            store
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(mk_idx(n), Bytes::from_static(b"v"))],
                )
                .await
                .unwrap();
            store
                .write_batch(Uuid::new_v4(), &[Mutation::delete(mk_idx(n))])
                .await
                .unwrap();
        }
        store
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(mk_idx(200), Bytes::from_static(b"due"))],
            )
            .await
            .unwrap();

        let idx_query = Query {
            table: TableId(7),
            scan: Scan::Range {
                namespace: 6,
                start: Bytes::from_static(b"00E"),
                end: Bytes::from_static(b"00F"),
            },
        };
        let ip1 = store.scan(idx_query.clone(), limit, None).await.unwrap();
        assert_eq!(ip1.rows.len(), 1);
        assert_eq!(ip1.rows[0].0, mk_idx(200));

        // Re-inserting an earlier wake key inside the dead gap MUST immediately be visible!
        store
            .write_batch(
                Uuid::new_v4(),
                &[Mutation::put(mk_idx(7), Bytes::from_static(b"earlier"))],
            )
            .await
            .unwrap();
        let ip2 = store.scan(idx_query, limit, None).await.unwrap();
        assert_eq!(ip2.rows.len(), 2);
        assert_eq!(ip2.rows[0].0, mk_idx(7));
        assert_eq!(ip2.rows[1].0, mk_idx(200));
    }
}

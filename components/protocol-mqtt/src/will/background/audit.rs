use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::errors::BrokerError;
use bytes::Bytes;
use log::warn;
use partition_client::{Cursor, Key, PageLimit, Query, Scan, TableId};
use tokio::time;
use uuid::Uuid;

use super::super::{ABORTED_TOMBSTONE_GRACE_MS, NS_WILL, WillCoordinator, parse_row_key};
use super::{Cadence, ORPHAN_GRACE, Schedule};
use crate::client_hash::parse_client_bucket_key;
use crate::session_store::{
    NS_SESSION, PurgeMarker, SessionRoot, SessionRowKey, WillDecision,
    parse_session_partition_client_id, parse_session_row_key,
};

impl WillCoordinator {
    /// Sample independently from the due path. A failed or backoff-delayed
    /// job is still overdue relative to its original MQTT deadline.
    pub(super) async fn sample_backlog(self: Arc<Self>) {
        let metrics = &self.ctx.metrics;
        let mut schedule = Schedule::new(Cadence::METRICS);
        loop {
            schedule.wait(&self).await;
            // Paginate ALL connected owners across all shards (never truncating at 1,024!)
            // before conditionally collecting unreferenced confirmed deaths.
            let mut active_owners: HashSet<(i32, u64)> = HashSet::new();
            let mut after: Option<(i32, u64)> = None;
            let mut complete = true;
            loop {
                match self.store.list_connected_owners(after, 1024).await {
                    Ok(page) => {
                        let full_page = page.len() >= 1024;
                        let last = page.last().copied();
                        active_owners.extend(page);
                        if !full_page {
                            break;
                        }
                        if last == after {
                            complete = false;
                            break;
                        }
                        after = last;
                    }
                    Err(e) => {
                        warn!(
                            "skipping broker death GC because cross-shard owner discovery failed: {e}"
                        );
                        complete = false;
                        break;
                    }
                }
            }
            if complete
                && self.ctx.registry.is_registered_alive()
                && let Err(e) = broker_core::cluster::gc_incarnation_deaths_except(
                    &self.ctx.store,
                    &active_owners,
                )
                .await
            {
                warn!("failed to collect old broker death records: {e}");
            }
            let Ok(now) = self.store.will_now_ms().await else {
                warn!("failed to sample MQTT Will clock");
                continue;
            };
            let Ok((counts, overdue)) = self.store.index_store().sample_will_backlog(now).await
            else {
                warn!("failed to sample MQTT Will backlog");
                continue;
            };
            for (gauge, count) in metrics.mqtt_will_work.iter().zip(counts) {
                gauge.store(count, Ordering::Relaxed);
            }
            metrics
                .mqtt_will_oldest_overdue_ms
                .store(overdue, Ordering::Relaxed);
            if let Ok(purge_backlog) = self.store.count_purge_work().await {
                metrics
                    .mqtt_session_purge_backlog
                    .store(purge_backlog, Ordering::Relaxed);
            }
        }
    }

    /// Throttled background scan of `NS_SESSION = 4` reconciling any `NS_SESSION` -> `NS_INDEX` discovery drift
    /// (e.g. a broker crashing in the ~1 ms gap between `NS_SESSION` commit and `NS_INDEX` sync).
    pub(super) async fn audit_sessions(self: Arc<Self>) {
        let kv = &self.ctx.kv;
        let table = TableId(self.ctx.config.mqtt_retained_table_id);
        let mut scan = SessionAuditScan::default();
        let mut schedule = Schedule::new(Cadence::SESSION_AUDIT);
        let mut stalls = 0_u32;
        let limit = PageLimit {
            items: 512,
            bytes: 1024 * 1024,
        };
        loop {
            if scan.cursor.is_none() && stalls == 0 {
                schedule.wait(&self).await;
            }
            if !self.ctx.registry.is_registered_alive() {
                scan = SessionAuditScan::default();
                stalls = 0;
                continue;
            }
            let query = scan.query(table);
            match kv.scan(query, limit, scan.cursor.take()).await {
                Ok(page) => {
                    let now = match self.store.will_now_ms().await {
                        Ok(t) => t,
                        Err(_) => {
                            time::sleep(Duration::from_millis(50)).await;
                            continue;
                        }
                    };
                    for (key, rec) in page.rows {
                        if !scan.advance(&key) {
                            continue;
                        }
                        stalls = 0;
                        let Some(client_id) = parse_session_partition_client_id(&key.partition.key)
                        else {
                            continue;
                        };
                        match parse_session_row_key(&key.row) {
                            Some(SessionRowKey::Root) => match SessionRoot::decode(rec.value) {
                                Ok(root) => {
                                    if self
                                        .store
                                        .reconcile_session_index_from_kv(
                                            client_id,
                                            &root,
                                            rec.revision,
                                        )
                                        .await
                                        .is_ok()
                                    {
                                        self.ctx
                                            .metrics
                                            .mqtt_session_reconciled_drift_total
                                            .fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Err(e) => {
                                    self.ctx
                                        .metrics
                                        .mqtt_session_corrupt_records_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    warn!("corrupt SessionRoot in audit_sessions: {e}");
                                }
                            },
                            Some(SessionRowKey::WillDecision(will_id)) => {
                                match WillDecision::decode(rec.value, will_id) {
                                    Ok(WillDecision::Aborted { aborted_at_ms }) => {
                                        if now
                                            >= aborted_at_ms
                                                .saturating_add(ABORTED_TOMBSTONE_GRACE_MS)
                                        {
                                            let _ = self
                                                .store
                                                .session_store()
                                                .delete_will_decision(
                                                    client_id,
                                                    will_id,
                                                    rec.revision,
                                                )
                                                .await;
                                        }
                                    }
                                    Ok(dec) => {
                                        if self
                                            .store
                                            .sync_will_work_from_decision(
                                                client_id,
                                                will_id,
                                                dec,
                                                rec.revision,
                                                now,
                                            )
                                            .await
                                            .is_ok()
                                        {
                                            match dec {
                                                WillDecision::Ready { .. } => {
                                                    self.notify_ready(client_id);
                                                }
                                                WillDecision::Cancelled { .. }
                                                | WillDecision::Aborted { .. } => {
                                                    self.notify_cleanup(client_id);
                                                }
                                                WillDecision::Waiting { due_at_ms, .. } => {
                                                    self.arm_waiting_will(client_id, due_at_ms);
                                                }
                                                WillDecision::Armed { .. } => {}
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        self.ctx
                                            .metrics
                                            .mqtt_session_corrupt_records_total
                                            .fetch_add(1, Ordering::Relaxed);
                                        warn!(
                                            "corrupt WillDecision {will_id} in audit_sessions: {e}"
                                        );
                                    }
                                }
                            }
                            Some(SessionRowKey::PurgeMarker(gen_id)) => {
                                match PurgeMarker::decode(rec.value, gen_id) {
                                    Ok(marker) => {
                                        let _ = self
                                            .store
                                            .enqueue_purge_work(
                                                client_id,
                                                marker.generation,
                                                marker.created_at_ms,
                                                now,
                                            )
                                            .await;
                                        self.notify_purge(client_id);
                                    }
                                    Err(e) => {
                                        self.ctx
                                            .metrics
                                            .mqtt_session_corrupt_records_total
                                            .fetch_add(1, Ordering::Relaxed);
                                        warn!(
                                            "corrupt PurgeMarker {gen_id} in audit_sessions: {e}"
                                        );
                                    }
                                }
                            }
                            Some(SessionRowKey::Child { .. }) | None => {}
                        }
                    }
                    scan.cursor = page.next;
                    if scan.cursor.is_none() {
                        scan = SessionAuditScan::default();
                        stalls = 0;
                    } else {
                        // Throttle between pages so audit never starves hot session shards.
                        time::sleep(Duration::from_millis(50)).await;
                    }
                }
                Err(e) => {
                    scan.restart();
                    stalls = stalls.saturating_add(1);
                    if matches!(e, partition_client::Error::StaleCursor { .. }) {
                        self.ctx
                            .metrics
                            .mqtt_session_stale_cursor_restarts_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        warn!("MQTT session audit scan failed: {e}");
                    }
                    if stalls >= 8 {
                        stalls = 0;
                    } else {
                        time::sleep(Duration::from_millis(10 << stalls)).await;
                    }
                }
            }
        }
    }

    /// A stage RPC can land after its timed-out reservation was cleaned up.
    /// This audit only discovers garbage; it never dispatches scanned bytes.
    pub(super) async fn audit_wills(self: Arc<Self>) {
        let kv = &self.ctx.kv;
        let table = TableId(self.ctx.config.mqtt_retained_table_id);
        let mut scan = AuditScan::default();
        let mut schedule = Schedule::new(Cadence::AUDIT);
        let mut stalls = 0_u32;
        loop {
            if scan.cursor.is_none() && stalls == 0 {
                schedule.wait(&self).await;
            }
            if !self.ctx.registry.is_registered_alive() {
                scan = AuditScan::default();
                stalls = 0;
                continue;
            }
            let query = scan.query(table);
            match kv
                .scan(query, PageLimit::default(), scan.cursor.take())
                .await
            {
                Ok(page) => {
                    let mut candidates = HashSet::new();
                    for (key, _) in page.rows {
                        if !scan.advance(&key) {
                            continue;
                        }
                        stalls = 0;
                        if let Some(client_id) = parse_client_bucket_key(&key.partition.key)
                            && let Some(id) = parse_row_key(&key.row)
                        {
                            candidates.insert((client_id.to_owned(), id));
                        }
                    }
                    if let Err(e) = self.audit_page(candidates).await {
                        warn!("MQTT Will orphan audit deferred: {e}");
                    }
                    scan.cursor = page.next;
                    if scan.cursor.is_none() {
                        scan = AuditScan::default();
                        stalls = 0;
                    } else {
                        // Prefer advancing an existing revision before writes
                        // invalidate it; yield between bounded pages.
                        tokio::task::yield_now().await;
                    }
                }
                Err(e) => {
                    scan.restart();
                    stalls = stalls.saturating_add(1);
                    if matches!(e, partition_client::Error::StaleCursor { .. }) {
                        self.ctx
                            .metrics
                            .mqtt_will_stale_cursor_restarts_total
                            .fetch_add(1, Ordering::Relaxed);
                    } else {
                        warn!("MQTT Will audit scan failed: {e}");
                    }
                    if stalls >= 8 {
                        warn!(
                            "MQTT Will audit stalled; resuming at the incomplete client next pass"
                        );
                        stalls = 0;
                    } else {
                        time::sleep(Duration::from_millis(10 << stalls)).await;
                    }
                }
            }
        }
    }

    async fn audit_page(&self, mut candidates: HashSet<(String, Uuid)>) -> Result<(), BrokerError> {
        if candidates.is_empty() {
            return Ok(());
        }
        // One batched primary-key multi_get against NS_INDEX `shard || b"W"` (zero SQL).
        let items: Vec<(String, Uuid)> = candidates
            .iter()
            .map(|(cid, id)| (cid.clone(), *id))
            .collect();
        let known = self.store.index_store().existing_will_ids(&items).await?;
        candidates.retain(|(_, id)| !known.contains(id));
        if candidates.is_empty() {
            return Ok(());
        }
        time::sleep(ORPHAN_GRACE).await;
        for (client, id) in candidates {
            if !self.ctx.registry.is_registered_alive() {
                break;
            }
            // Never delete on an unavailable database, a missing work row
            // with a live session reference, or a lost cleanup race.
            if self.store.load_will_work(&client, id).await?.is_some() {
                continue;
            }
            if self
                .store
                .load_session(&client)
                .await?
                .is_some_and(|s| s.active_will_id == Some(id))
            {
                warn!("active MQTT Will {id} is missing its NS_INDEX work record");
                continue;
            }
            match self.wills.cleanup(&client, id).await {
                Ok(()) => {
                    self.ctx
                        .metrics
                        .mqtt_will_orphan_cleanups_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(e) => warn!("orphan MQTT Will {id} cleanup deferred: {e}"),
            }
        }
        Ok(())
    }
}

/// A cursor is bound to its exact query. On invalidation, restart at the
/// same ClientID *inclusively*: the group may contain many Will generations.
/// Keep the full high-water key so repeated restarts cannot repeat side effects.
#[derive(Default)]
struct AuditScan {
    start: Bytes,
    cursor: Option<Cursor>,
    last: Option<Key>,
}

impl AuditScan {
    fn query(&self, table: TableId) -> Query {
        Query {
            table,
            scan: Scan::Range {
                namespace: NS_WILL,
                start: self.start.clone(),
                // ClientIDs are exact UTF-8 bytes.
                end: Bytes::from_static(&[0xff]),
            },
        }
    }

    fn advance(&mut self, key: &Key) -> bool {
        if self.last.as_ref().is_some_and(|prev| key <= prev) {
            return false;
        }
        self.last = Some(key.clone());
        true
    }

    fn restart(&mut self) {
        self.cursor = None;
        if let Some(key) = &self.last {
            self.start = key.partition.key.clone();
        }
    }
}

#[derive(Default)]
struct SessionAuditScan {
    start: Bytes,
    cursor: Option<Cursor>,
    last: Option<Key>,
}

impl SessionAuditScan {
    fn query(&self, table: TableId) -> Query {
        Query {
            table,
            scan: Scan::Range {
                namespace: NS_SESSION,
                start: self.start.clone(),
                end: Bytes::from_static(&[0xff]),
            },
        }
    }

    fn advance(&mut self, key: &Key) -> bool {
        if self.last.as_ref().is_some_and(|prev| key <= prev) {
            return false;
        }
        self.last = Some(key.clone());
        true
    }

    fn restart(&mut self) {
        self.cursor = None;
        if let Some(key) = &self.last {
            self.start = key.partition.key.clone();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;
    use partition_client::{Partition, PartitionId, RangePartition};
    use partition_server::PartitionStore;
    use slatedb_wal::slatedb::{Db, config::Settings};

    #[tokio::test]
    async fn stale_cursor_revisits_incomplete_client_without_skipping_generations() {
        let table = TableId(1);
        let db = Db::builder("will-audit", Arc::new(InMemory::new()))
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
            .await
            .unwrap();
        let kv = PartitionStore::from_db(
            db,
            RangePartition {
                id: PartitionId(1),
                table,
                lower: None,
                upper: None,
            },
        )
        .await
        .unwrap();
        let mut keys = Vec::new();
        for &kind in b"bp" {
            for id in [1, 2] {
                let mut row = vec![kind];
                row.extend_from_slice(Uuid::from_u128(id).as_bytes());
                let key = Key::new(table, NS_WILL, "client", row);
                kv.put(Uuid::new_v4(), key.clone(), Bytes::new())
                    .await
                    .unwrap();
                keys.push(key);
            }
        }
        let mut scan = AuditScan::default();
        let limit = PageLimit {
            items: 1,
            ..PageLimit::default()
        };
        let initial = scan.query(table);
        let page = kv.scan(initial.clone(), limit, None).await.unwrap();
        assert!(scan.advance(&page.rows[0].0));
        assert_eq!(scan.query(table), initial);
        kv.put(
            Uuid::new_v4(),
            keys[0].clone(),
            Bytes::from_static(b"changed"),
        )
        .await
        .unwrap();
        assert!(matches!(
            kv.scan(initial, limit, page.next).await,
            Err(partition_client::Error::StaleCursor { .. })
        ));
        scan.restart();
        assert_eq!(scan.start.as_ref(), b"client");
        let mut remaining = Vec::new();
        loop {
            let page = kv
                .scan(scan.query(table), limit, scan.cursor.take())
                .await
                .unwrap();
            for (key, _) in page.rows {
                if scan.advance(&key) {
                    remaining.push(key);
                }
            }
            scan.cursor = page.next;
            if scan.cursor.is_none() {
                break;
            }
        }
        assert_eq!(remaining, keys[1..]);
    }

    #[test]
    fn will_audit_extracts_client_id_from_bucket_prefixed_partition_key() {
        let cid = "device-000042";
        let pk = crate::client_hash::client_bucket_key_bytes(cid);
        assert_eq!(parse_client_bucket_key(&pk), Some(cid));
        // Raw unprefixed keys must not be accepted as valid prefixed NS_WILL keys.
        assert_eq!(parse_client_bucket_key(cid.as_bytes()), None);
    }
}

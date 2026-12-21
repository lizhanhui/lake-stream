use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use quanta::Instant;

use bytes::{Bytes, BytesMut};
use client::{AppendEntryInput, ClusterClient};
use common::errors::StorageError;
use common::hasher::IdentityBuildHasher;
use common::types::{EntrySequence, ExtentInfo, ExtentState, Offset, StreamId, TimestampType};
use parking_lot::RwLock;
use tokio::sync::{oneshot, watch};

use crate::errors::{BrokerError, OffsetOutOfRangeSnafu};
use crate::metrics::BrokerMetrics;
use crate::record_batch::{ValidatedRecordBatch, patch_record_batch_for_fetch};

/// Max entries requested per single LakeStream `Read` RPC when fulfilling a Kafka `Fetch`.
const MAX_FETCH_ENTRIES_PER_READ: u32 = 4096;
/// TTL before refreshing `trim_offset` from StreamManager (`KB-002`).
const TRIM_REFRESH_TTL: Duration = Duration::from_secs(5);
/// Maximum cached historical (Sealed/Flushed) extents per partition.
const MAX_CACHED_SEALED_EXTENTS: usize = 32;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum TrimCacheState {
    /// Never refreshed from StreamManager yet on this broker.
    #[default]
    Cold,
    /// Explicitly invalidated via `invalidate_trim_cache`; next read or write
    /// refreshes synchronously from StreamManager before returning.
    Invalidated,
    /// Refreshed at the recorded instant; eligible for background stale-while-revalidate
    /// once `elapsed() >= TRIM_REFRESH_TTL`.
    Fresh(Instant),
}

struct ResetTrimRefreshOnDrop(Arc<AtomicBool>);

impl Drop for ResetTrimRefreshOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Cached extent topology for a single LakeStream partition stream.
#[derive(Debug, Default)]
struct CachedPartitionState {
    active_extent: Option<ExtentInfo>,
    sealed_extents: Vec<ExtentInfo>,
    trim_offset: u64,
    high_watermark: u64,
    leader_epoch: i32,
    trim_state: TrimCacheState,
    trim_generation: u64,
    trim_refreshing: Arc<AtomicBool>,
}

impl CachedPartitionState {
    fn find_covering_extent(&self, offset: u64) -> Option<ExtentInfo> {
        if let Some(ref active) = self.active_extent
            && offset >= active.start_offset
        {
            return Some(active.clone());
        }
        self.sealed_extents
            .iter()
            .find(|e| offset >= e.start_offset && offset < e.end_offset)
            .cloned()
    }

    fn record_extent(&mut self, info: ExtentInfo) {
        if info.epoch.0 > 0 {
            self.leader_epoch = self.leader_epoch.max(info.epoch.0 as i32);
        }
        if info.state == ExtentState::Mutable {
            self.active_extent = Some(info);
            return;
        }
        // Replace existing entry for the same extent_id or insert sorted.
        if let Some(slot) = self
            .sealed_extents
            .iter_mut()
            .find(|e| e.extent_id == info.extent_id)
        {
            *slot = info;
        } else {
            self.sealed_extents.push(info);
            self.sealed_extents.sort_by_key(|e| e.start_offset);
            if self.sealed_extents.len() > MAX_CACHED_SEALED_EXTENTS {
                let excess = self.sealed_extents.len() - MAX_CACHED_SEALED_EXTENTS;
                self.sealed_extents.drain(0..excess);
            }
        }
    }

    fn invalidate_extent(&mut self, extent_id: u32) {
        if let Some(ref active) = self.active_extent
            && active.extent_id == extent_id
        {
            self.active_extent = None;
        }
        self.sealed_extents.retain(|e| e.extent_id != extent_id);
    }
}

/// Result of appending one or more validated `RecordBatch v2` frames to a partition.
#[derive(Debug, Clone, Copy)]
pub struct AppendPartitionResult {
    pub base_offset: i64,
    pub next_offset: i64,
    pub log_append_time_ms: Option<i64>,
    pub log_start_offset: i64,
}

/// Result of fetching patched Kafka `RecordBatch v2` bytes from a partition.
#[derive(Debug, Clone)]
pub struct FetchPartitionResult {
    pub records: Bytes,
    pub high_watermark: i64,
    pub log_start_offset: i64,
    pub leader_epoch: i32,
}

/// Manages partition-level data plane operations against LakeStream:
/// - Lock-free `PartitionExtentCache` (`papaya::HashMap`) eliminating per-Fetch SM/MySQL `Seek`s
/// - In-memory `PartitionNotifier` (`tokio::sync::watch`) for sub-millisecond Fetch long-poll wakeups
/// - Zero-decompression `RecordBatch v2` append & header-patched Fetch
/// - Strict quorum-committed High Watermark (`KB-001`) and TTL-refreshed `trim_offset` (`KB-002`)
pub struct PartitionLogManager {
    cluster_client: Arc<ClusterClient>,
    metrics: Arc<BrokerMetrics>,
    extent_cache: papaya::HashMap<StreamId, Arc<RwLock<CachedPartitionState>>, IdentityBuildHasher>,
    notifiers: papaya::HashMap<StreamId, Arc<watch::Sender<u64>>, IdentityBuildHasher>,
}

impl PartitionLogManager {
    pub fn new(cluster_client: Arc<ClusterClient>, metrics: Arc<BrokerMetrics>) -> Self {
        Self {
            cluster_client,
            metrics,
            extent_cache: papaya::HashMap::with_hasher(IdentityBuildHasher),
            notifiers: papaya::HashMap::with_hasher(IdentityBuildHasher),
        }
    }

    pub fn cluster_client(&self) -> &Arc<ClusterClient> {
        &self.cluster_client
    }

    fn get_or_init_cache(&self, stream_id: StreamId) -> Arc<RwLock<CachedPartitionState>> {
        let guard = self.extent_cache.pin();
        if let Some(entry) = guard.get(&stream_id) {
            return entry.clone();
        }
        let fresh = Arc::new(RwLock::new(CachedPartitionState::default()));
        match guard.try_insert(stream_id, fresh.clone()) {
            Ok(_) => fresh,
            Err(existing) => existing.current.clone(),
        }
    }

    fn get_or_init_notifier(&self, stream_id: StreamId) -> Arc<watch::Sender<u64>> {
        let guard = self.notifiers.pin();
        if let Some(tx) = guard.get(&stream_id) {
            return tx.clone();
        }
        let (tx, _) = watch::channel(0u64);
        let tx = Arc::new(tx);
        match guard.try_insert(stream_id, tx.clone()) {
            Ok(_) => tx,
            Err(existing) => existing.current.clone(),
        }
    }

    /// Subscribe to local append notifications for long-polling Kafka `Fetch`.
    pub fn subscribe(&self, stream_id: StreamId) -> watch::Receiver<u64> {
        self.get_or_init_notifier(stream_id).subscribe()
    }

    /// Notify local long-polling `Fetch` waiters that `new_hwm` is now quorum-committed.
    pub fn notify_offset(&self, stream_id: StreamId, new_hwm: u64) {
        let tx = self.get_or_init_notifier(stream_id);
        tx.send_if_modified(|cur| {
            if new_hwm > *cur {
                *cur = new_hwm;
                true
            } else {
                false
            }
        });
    }

    /// Return the authoritative `(log_start_offset, high_watermark)` for `stream_id`
    /// without reading records (used for byte-capped Fetch partitions, `KB2-001`).
    pub async fn partition_bounds(&self, stream_id: StreamId) -> Result<(i64, i64), BrokerError> {
        let trim = self.get_or_refresh_trim_offset(stream_id).await?;
        let hwm = self.cluster_client.query_primary_offset(stream_id).await?.0;
        let cache = self.get_or_init_cache(stream_id);
        cache.write().high_watermark = hwm;
        Ok((trim as i64, hwm as i64))
    }

    /// Return the latest observed LakeStream epoch for `stream_id` (defaults to 1 before first observation).
    pub fn cached_leader_epoch(&self, stream_id: StreamId) -> i32 {
        let guard = self.extent_cache.pin();
        guard
            .get(&stream_id)
            .map(|st| st.read().leader_epoch.max(1))
            .unwrap_or(1)
    }

    /// Force-invalidate cached `trim_offset` (e.g., for testing or immediate retention refresh).
    pub fn invalidate_trim_cache(&self, stream_id: StreamId) {
        if let Some(st) = self.extent_cache.pin().get(&stream_id) {
            let mut guard = st.write();
            guard.trim_state = TrimCacheState::Invalidated;
            guard.trim_generation = guard.trim_generation.wrapping_add(1);
        }
    }

    /// Drop cached state for a deleted partition stream.
    pub fn evict_stream(&self, stream_id: StreamId) {
        self.extent_cache.pin().remove(&stream_id);
        self.notifiers.pin().remove(&stream_id);
    }

    /// Append one or more validated `RecordBatch v2` frames to `stream_id`, notifying
    /// `on_enqueued` immediately after the `AppendBatch` frame enters `StreamClient`'s FIFO
    /// writer channel so pipelined Kafka `ProduceRequest`s preserve TCP arrival order.
    #[fastrace::trace(name = "broker.append_record_batches")]
    pub async fn append_record_batches(
        &self,
        stream_id: StreamId,
        timestamp_type: TimestampType,
        batches: Vec<ValidatedRecordBatch>,
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendPartitionResult, BrokerError> {
        let batch_count = batches.len() as u64;
        let total_bytes: u64 = batches.iter().map(|b| b.raw.len() as u64).sum();

        let entries: Vec<AppendEntryInput> = batches
            .into_iter()
            .map(|b| AppendEntryInput {
                sequence: b.is_idempotent().then_some(EntrySequence {
                    producer_id: b.producer_id,
                    producer_epoch: b.producer_epoch,
                    base_sequence: b.base_sequence,
                }),
                payload: b.raw,
                offset_span: b.offset_span,
                timestamp_ms: b.timestamp_ms,
            })
            .collect();

        let res = self
            .cluster_client
            .append_entries(stream_id, &entries, on_enqueued)
            .await?;
        let base_offset = res.base_offset.0;
        let next_offset = base_offset.saturating_add(res.offset_span as u64);

        let cache = self.get_or_init_cache(stream_id);
        let (log_start_offset, needs_sync_refresh, spawn_bg_refresh) = {
            let mut state = cache.write();
            if res.epoch.0 > 0 {
                state.leader_epoch = state.leader_epoch.max(res.epoch.0 as i32);
            }
            if next_offset > state.high_watermark {
                state.high_watermark = next_offset;
            }
            if res.trim_offset > state.trim_offset {
                state.trim_offset = res.trim_offset;
            }
            match state.trim_state {
                TrimCacheState::Fresh(at) if at.elapsed() < TRIM_REFRESH_TTL => {
                    (state.trim_offset, false, None)
                }
                TrimCacheState::Fresh(_) | TrimCacheState::Cold => {
                    let bg = state
                        .trim_refreshing
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                        .ok()
                        .map(|_| (state.trim_generation, Arc::clone(&state.trim_refreshing)));
                    (state.trim_offset, false, bg)
                }
                TrimCacheState::Invalidated => (state.trim_offset, true, None),
            }
        };
        let log_start_offset = if needs_sync_refresh {
            self.force_refresh_trim_offset(stream_id)
                .await
                .unwrap_or(log_start_offset)
                .max(res.trim_offset)
        } else {
            if let Some((start_gen, refreshing)) = spawn_bg_refresh {
                self.spawn_background_trim_refresh(stream_id, &cache, start_gen, refreshing);
            }
            log_start_offset
        };

        self.notify_offset(stream_id, next_offset);
        self.metrics
            .add_ticker(&self.metrics.produce_batches_total, batch_count);
        self.metrics
            .add_ticker(&self.metrics.produce_bytes_total, total_bytes);

        let log_append_time_ms = if timestamp_type == TimestampType::LogAppendTime {
            Some(res.timestamp_ms as i64)
        } else {
            None
        };

        Ok(AppendPartitionResult {
            base_offset: base_offset as i64,
            next_offset: next_offset as i64,
            log_append_time_ms,
            log_start_offset: log_start_offset as i64,
        })
    }

    /// Fetch up to `max_bytes` of patched `RecordBatch v2` bytes starting at `fetch_offset`.
    ///
    /// Guarantees (`KB-001`, `KB-002`):
    /// - Active reads execute strictly on the Primary (`quorum_committed_offset`), never hedging to a Secondary.
    /// - Cold `Sealed` / `Flushed` reads query the live Primary for the authoritative stream-level
    ///   `high_watermark` so `FetchResponse.high_watermark` is never truncated to a historical extent's `end_offset`.
    /// - Every Fetch refreshes `trim_offset` on `TRIM_REFRESH_TTL`, returning `OFFSET_OUT_OF_RANGE`
    ///   when `fetch_offset < trim_offset` and publishing `log_start_offset == trim_offset`.
    /// - Authoritative Primary `high_watermark` replaces the cached value rather than latching upward.
    #[fastrace::trace(name = "broker.fetch_partition")]
    pub async fn fetch_partition(
        &self,
        stream_id: StreamId,
        timestamp_type: TimestampType,
        fetch_offset: i64,
        max_bytes: usize,
    ) -> Result<FetchPartitionResult, BrokerError> {
        let cache = self.get_or_init_cache(stream_id);
        let log_start_offset = self.get_or_refresh_trim_offset(stream_id).await?;

        if fetch_offset < 0 || (fetch_offset as u64) < log_start_offset {
            let hwm = self
                .cluster_client
                .query_primary_offset(stream_id)
                .await
                .map(|o| o.0)
                .unwrap_or(log_start_offset);
            cache.write().high_watermark = hwm;
            return OffsetOutOfRangeSnafu {
                offset: fetch_offset,
                low: log_start_offset as i64,
                high: hwm as i64,
            }
            .fail();
        }

        let mut cursor = fetch_offset as u64;
        let effective_max_bytes = max_bytes.max(1);
        let mut out = BytesMut::new();
        // Only populated from an Active Primary read (never from a Sealed/Flushed extent bound).
        let mut authoritative_hwm: Option<u64> = None;
        // Loop across extent boundaries until `max_bytes` is filled or we reach the active tail.
        let mut max_observed_epoch: i32 = cache.read().leader_epoch.max(1);
        for _hop in 0..8 {
            if !out.is_empty() && out.len() >= effective_max_bytes {
                break;
            }
            let remaining_bytes = effective_max_bytes.saturating_sub(out.len()).max(1);
            let req_max_bytes = remaining_bytes.min(u32::MAX as usize) as u32;

            let cached_ext = { cache.read().find_covering_extent(cursor) };
            let (records, is_live_active_primary, ext_epoch, resp_hwm, reached_tail) =
                match cached_ext {
                    Some(ext) => {
                        self.metrics
                            .add_ticker(&self.metrics.extent_cache_hits_total, 1);
                        match self
                            .cluster_client
                            .read_extent_bounded(
                                stream_id,
                                &ext,
                                Offset(cursor),
                                MAX_FETCH_ENTRIES_PER_READ,
                                req_max_bytes,
                            )
                            .await
                        {
                            Ok((recs, hwm, tail, is_active_primary)) => {
                                // Detect autonomous within-epoch rollover or post-seal read on a cached
                                // Active extent: if `!is_active_primary`, evict stale `active_extent`
                                // immediately and never trust its node-local `hwm` as authoritative.
                                let rollover_detected = ext.state == ExtentState::Mutable
                                    && recs.is_empty()
                                    && hwm.0 > cursor;
                                if rollover_detected
                                    || (ext.state == ExtentState::Mutable
                                        && recs.is_empty()
                                        && cursor > hwm.0)
                                {
                                    cache.write().invalidate_extent(ext.extent_id);
                                    self.seek_and_read(
                                        stream_id,
                                        &cache,
                                        cursor,
                                        req_max_bytes,
                                        out.is_empty(),
                                    )
                                    .await?
                                } else {
                                    if ext.state == ExtentState::Mutable && !is_active_primary {
                                        cache.write().invalidate_extent(ext.extent_id);
                                    }
                                    let live_active =
                                        ext.state == ExtentState::Mutable && is_active_primary;
                                    (recs, live_active, ext.epoch.0 as i32, hwm, tail)
                                }
                            }
                            Err(_) => {
                                // Replica died, extent flushed/evicted, or stale metadata: refresh via Seek.
                                cache.write().invalidate_extent(ext.extent_id);
                                self.seek_and_read(
                                    stream_id,
                                    &cache,
                                    cursor,
                                    req_max_bytes,
                                    out.is_empty(),
                                )
                                .await?
                            }
                        }
                    }
                    None => {
                        self.seek_and_read(stream_id, &cache, cursor, req_max_bytes, out.is_empty())
                            .await?
                    }
                };

            // KB2-004: Keep cached leader_epoch monotonic so historical extent reads never lower it.
            let batch_epoch = if ext_epoch > 0 {
                max_observed_epoch = max_observed_epoch.max(ext_epoch);
                ext_epoch
            } else {
                max_observed_epoch
            };
            if is_live_active_primary {
                authoritative_hwm = Some(resp_hwm.0);
            }

            if records.is_empty() {
                break;
            }

            let mut hit_byte_cap = false;
            for rec in records {
                // KIP-74: always emit at least one complete RecordBatch even if it exceeds max_bytes.
                if !out.is_empty() && out.len() + rec.payload.len() > effective_max_bytes {
                    hit_byte_cap = true;
                    break;
                }
                patch_record_batch_for_fetch(
                    &rec.payload,
                    rec.offset.0 as i64,
                    batch_epoch,
                    timestamp_type,
                    rec.timestamp_ms as i64,
                    &mut out,
                )?;
                cursor = rec.next_offset().0;
            }

            if reached_tail || hit_byte_cap {
                break;
            }
        }

        // KB-001: If we only served Sealed/Flushed extents (e.g., cold S3 read), query the live
        // Primary's authoritative quorum High Watermark rather than publishing the extent's end_offset!
        let final_hwm = match authoritative_hwm {
            Some(hwm) => hwm,
            None => self.cluster_client.query_primary_offset(stream_id).await?.0,
        };

        // Replace cached HWM with authoritative Primary truth (never latch upward past a real lower HWM),
        // while keeping `leader_epoch` strictly monotonic (`KB2-004`).
        {
            let mut state = cache.write();
            state.high_watermark = final_hwm;
            if max_observed_epoch > state.leader_epoch {
                state.leader_epoch = max_observed_epoch;
            }
        }

        // If empty and requested offset is past authoritative HWM, enforce Kafka OFFSET_OUT_OF_RANGE.
        if out.is_empty() && (fetch_offset as u64) > final_hwm {
            let trim = self.force_refresh_trim_offset(stream_id).await?;
            return OffsetOutOfRangeSnafu {
                offset: fetch_offset,
                low: trim as i64,
                high: final_hwm as i64,
            }
            .fail();
        }

        let bytes = out.freeze();

        Ok(FetchPartitionResult {
            records: bytes,
            high_watermark: final_hwm as i64,
            log_start_offset: log_start_offset as i64,
            leader_epoch: max_observed_epoch,
        })
    }

    /// Cache-miss path: resolve covering extent via `StreamManager::Seek`, populate cache, and read.
    async fn seek_and_read(
        &self,
        stream_id: StreamId,
        cache: &Arc<RwLock<CachedPartitionState>>,
        cursor: u64,
        req_max_bytes: u32,
        is_first_hop: bool,
    ) -> Result<(Vec<common::types::StreamRecord>, bool, i32, Offset, bool), BrokerError> {
        self.metrics
            .add_ticker(&self.metrics.extent_cache_misses_total, 1);

        // A fresh Seek can still name the sealed predecessor until the SM applies
        // its rollover. Never expose that replica's local watermark as a Kafka HWM.
        let mut delays = [1, 2, 4, 8, 16, 32, 64].into_iter();
        loop {
            let info = match self
                .cluster_client
                .seek_extent(stream_id, Offset(cursor))
                .await
            {
                Ok(info) => info,
                Err(StorageError::InvalidOffset { .. }) => {
                    let hwm = self.cluster_client.query_primary_offset(stream_id).await?.0;
                    let trim = self.force_refresh_trim_offset(stream_id).await?;
                    cache.write().high_watermark = hwm;
                    if !is_first_hop || (cursor == hwm && cursor >= trim) {
                        return Ok((
                            Vec::new(),
                            true,
                            cache.read().leader_epoch.max(1),
                            Offset(hwm),
                            true,
                        ));
                    }
                    // A missing successor is not a retention event. Share the stale
                    // predecessor's retry budget even if the two responses alternate.
                    if (trim..hwm).contains(&cursor) {
                        let Some(delay) = delays.next() else {
                            return crate::errors::FetchMetadataTimeoutSnafu {
                                stream_id,
                                offset: cursor,
                            }
                            .fail();
                        };
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                        continue;
                    }
                    return OffsetOutOfRangeSnafu {
                        offset: cursor as i64,
                        low: trim as i64,
                        high: hwm as i64,
                    }
                    .fail();
                }
                Err(e) => return Err(e.into()),
            };
            let mutable = info.state == ExtentState::Mutable;
            let result = self
                .cluster_client
                .read_extent_bounded(
                    stream_id,
                    &info,
                    Offset(cursor),
                    MAX_FETCH_ENTRIES_PER_READ,
                    req_max_bytes,
                )
                .await;
            let (recs, hwm, tail, active) = match result {
                Err(e @ StorageError::ExtentImmutable { .. }) if mutable => {
                    cache.write().invalidate_extent(info.extent_id);
                    let Some(delay) = delays.next() else {
                        return Err(e.into());
                    };
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    continue;
                }
                Err(StorageError::InvalidOffset { .. }) if info.s3_key.is_none() => {
                    // Memory eviction may precede the quorum seal notification.
                    // Re-seek so only a committed floor can trigger a Kafka reset.
                    cache.write().invalidate_extent(info.extent_id);
                    let Some(delay) = delays.next() else {
                        return crate::errors::FetchMetadataTimeoutSnafu {
                            stream_id,
                            offset: cursor,
                        }
                        .fail();
                    };
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    continue;
                }
                other => other?,
            };
            let epoch = info.epoch.0 as i32;
            if mutable && !active {
                cache.write().invalidate_extent(info.extent_id);
            } else {
                cache.write().record_extent(info);
            }
            return Ok((recs, mutable && active, epoch, hwm, tail));
        }
    }

    async fn get_or_refresh_trim_offset(&self, stream_id: StreamId) -> Result<u64, BrokerError> {
        let cache = self.get_or_init_cache(stream_id);
        let mut spawn_bg = None;
        {
            let state = cache.read();
            match state.trim_state {
                TrimCacheState::Fresh(at) if at.elapsed() < TRIM_REFRESH_TTL => {
                    return Ok(state.trim_offset);
                }
                TrimCacheState::Fresh(_) => {
                    let trim = state.trim_offset;
                    if state
                        .trim_refreshing
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                        .is_ok()
                    {
                        spawn_bg =
                            Some((state.trim_generation, Arc::clone(&state.trim_refreshing)));
                    }
                    drop(state);
                    if let Some((start_gen, refreshing)) = spawn_bg {
                        self.spawn_background_trim_refresh(
                            stream_id, &cache, start_gen, refreshing,
                        );
                    }
                    return Ok(trim);
                }
                TrimCacheState::Cold | TrimCacheState::Invalidated => {}
            }
        }
        self.force_refresh_trim_offset(stream_id).await
    }

    fn spawn_background_trim_refresh(
        &self,
        stream_id: StreamId,
        cache: &Arc<RwLock<CachedPartitionState>>,
        start_gen: u64,
        refreshing: Arc<AtomicBool>,
    ) {
        let client = Arc::clone(&self.cluster_client);
        let cache = Arc::clone(cache);
        tokio::spawn(async move {
            let _reset = ResetTrimRefreshOnDrop(refreshing);
            let res = client.stream_trim_offset(stream_id).await;
            let now = Instant::now();
            let mut state = cache.write();
            if state.trim_generation != start_gen {
                return;
            }
            match res {
                Ok(trim) => {
                    state.trim_offset = state.trim_offset.max(trim);
                    state.trim_state = TrimCacheState::Fresh(now);
                }
                Err(_) => {
                    // Back off for another TRIM_REFRESH_TTL on transient SM errors.
                    state.trim_state = TrimCacheState::Fresh(now);
                }
            }
        });
    }

    async fn force_refresh_trim_offset(&self, stream_id: StreamId) -> Result<u64, BrokerError> {
        let trim = self.cluster_client.stream_trim_offset(stream_id).await?;
        let cache = self.get_or_init_cache(stream_id);
        {
            let mut state = cache.write();
            state.trim_offset = state.trim_offset.max(trim);
            state.trim_state = TrimCacheState::Fresh(Instant::now());
            state.trim_generation = state.trim_generation.wrapping_add(1);
            Ok(state.trim_offset)
        }
    }

    /// Read raw LakeStream [`common::types::StreamRecord`] entries starting at `from_offset`
    /// using the shared `PartitionExtentCache` (0 SM/MySQL calls on hot tail).
    ///
    /// Used by `protocol-mqtt`'s `StreamTailer` so each entry can be topic-peeked via
    /// [`crate::record_batch::peek_canonical_topic`] before decoding `RecordBatch v2` payloads.
    pub async fn read_raw_entries(
        &self,
        stream_id: StreamId,
        from_offset: u64,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<(Vec<common::types::StreamRecord>, u64 /* hwm */), BrokerError> {
        let cache = self.get_or_init_cache(stream_id);
        let cached_ext = { cache.read().find_covering_extent(from_offset) };
        let (records, is_live_active, resp_hwm) = match cached_ext {
            Some(ext) => {
                self.metrics
                    .add_ticker(&self.metrics.extent_cache_hits_total, 1);
                match self
                    .cluster_client
                    .read_extent_bounded(
                        stream_id,
                        &ext,
                        Offset(from_offset),
                        max_entries.max(1),
                        max_bytes.max(1),
                    )
                    .await
                {
                    Ok((recs, hwm, _tail, is_active_primary)) => {
                        let rollover = ext.state == ExtentState::Mutable
                            && recs.is_empty()
                            && (hwm.0 > from_offset || from_offset > hwm.0);
                        if rollover {
                            cache.write().invalidate_extent(ext.extent_id);
                            let (r, live, _, h, _) = self
                                .seek_and_read(
                                    stream_id,
                                    &cache,
                                    from_offset,
                                    max_bytes.max(1),
                                    true,
                                )
                                .await?;
                            (r, live, h)
                        } else {
                            if ext.state == ExtentState::Mutable && !is_active_primary {
                                cache.write().invalidate_extent(ext.extent_id);
                            }
                            (
                                recs,
                                ext.state == ExtentState::Mutable && is_active_primary,
                                hwm,
                            )
                        }
                    }
                    Err(_) => {
                        cache.write().invalidate_extent(ext.extent_id);
                        let (r, live, _, h, _) = self
                            .seek_and_read(stream_id, &cache, from_offset, max_bytes.max(1), true)
                            .await?;
                        (r, live, h)
                    }
                }
            }
            None => {
                let (r, live, _, h, _) = self
                    .seek_and_read(stream_id, &cache, from_offset, max_bytes.max(1), true)
                    .await?;
                (r, live, h)
            }
        };

        let hwm = if is_live_active {
            resp_hwm.0
        } else {
            self.cluster_client
                .query_primary_offset(stream_id)
                .await
                .map(|o| o.0)
                .unwrap_or(resp_hwm.0)
        };
        cache.write().high_watermark = hwm;
        Ok((records, hwm))
    }

    /// Kafka `ListOffsets` resolution:
    /// - `-2` (`EARLIEST`): returns `(trim_offset, -1)`
    /// - `-1` (`LATEST`): returns `(quorum_high_watermark, -1)`
    /// - `>= 0` (by timestamp): delegates to `ClusterClient::lookup_timestamp`
    pub async fn lookup_offset(
        &self,
        stream_id: StreamId,
        timestamp_req: i64,
    ) -> Result<(i64 /* offset */, i64 /* timestamp */), BrokerError> {
        match timestamp_req {
            -2 => {
                let trim = self.force_refresh_trim_offset(stream_id).await?;
                Ok((trim as i64, -1))
            }
            -1 => {
                let hwm = self.cluster_client.query_primary_offset(stream_id).await?.0;
                let cache = self.get_or_init_cache(stream_id);
                cache.write().high_watermark = hwm;
                Ok((hwm as i64, -1))
            }
            ts if ts >= 0 => {
                let res = self
                    .cluster_client
                    .lookup_timestamp(stream_id, ts as u64)
                    .await?;
                match res.matched_timestamp_ms {
                    Some(matched_ts) => Ok((res.offset.0 as i64, matched_ts as i64)),
                    None => Ok((-1, -1)),
                }
            }
            other => crate::errors::InvalidConfigSnafu {
                message: format!("unsupported ListOffsets timestamp {other}"),
            }
            .fail(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{Epoch, ReplicaDetail};

    fn make_extent(id: u32, start: u64, end: u64, state: ExtentState) -> ExtentInfo {
        ExtentInfo {
            extent_id: id,
            start_offset: start,
            end_offset: end,
            state,
            epoch: Epoch(1),
            replicas: vec![ReplicaDetail {
                node_addr: "127.0.0.1:9801".to_string(),
                role: 0,
                is_alive: true,
            }],
            s3_key: None,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
        }
    }

    #[test]
    fn cached_partition_state_extent_lookup_and_invalidation() {
        let mut st = CachedPartitionState::default();
        st.record_extent(make_extent(1, 0, 100, ExtentState::Flushed));
        st.record_extent(make_extent(2, 100, 200, ExtentState::Immutable));
        st.record_extent(make_extent(3, 200, 200, ExtentState::Mutable));

        assert_eq!(st.find_covering_extent(0).unwrap().extent_id, 1);
        assert_eq!(st.find_covering_extent(99).unwrap().extent_id, 1);
        assert_eq!(st.find_covering_extent(150).unwrap().extent_id, 2);
        assert_eq!(st.find_covering_extent(200).unwrap().extent_id, 3);
        assert_eq!(st.find_covering_extent(500).unwrap().extent_id, 3);

        st.invalidate_extent(3);
        assert!(st.find_covering_extent(200).is_none());
        assert_eq!(st.find_covering_extent(150).unwrap().extent_id, 2);
    }

    #[test]
    fn trim_cache_state_distinguishes_cold_fresh_and_invalidated() {
        let mut st = CachedPartitionState::default();
        assert_eq!(st.trim_state, TrimCacheState::Cold);
        st.trim_state = TrimCacheState::Fresh(Instant::now());
        assert!(matches!(st.trim_state, TrimCacheState::Fresh(_)));
        st.trim_state = TrimCacheState::Invalidated;
        st.trim_generation = st.trim_generation.wrapping_add(1);
        assert_eq!(st.trim_state, TrimCacheState::Invalidated);
        assert_eq!(st.trim_generation, 1);
    }
}

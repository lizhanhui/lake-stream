use std::time::Duration;

use common::types::{Epoch, ExtentId, StorageClass, StreamId};
use futures_util::future;
use log::warn;

use super::{EnClientPool, StreamManagerStore};
use crate::metadata::MetadataStore;

impl StreamManagerStore {
    /// Deliver Phase 2 `SealExtentNodeCommit` to every live replica of a sealed
    /// extent with up to `max_attempts` inline retries, clearing
    /// `extent.commit_pending = 0` only once every still-live replica has
    /// acknowledged (ISSUE5-001).
    ///
    /// Returns `true` if commit delivery is complete (and `commit_pending` cleared).
    pub(super) async fn deliver_seal_phase2_commits(
        store: MetadataStore,
        pool: EnClientPool,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
    ) -> bool {
        Self::deliver_seal_phase2_commits_with_attempts(
            store,
            pool,
            stream_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
            3,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn deliver_seal_phase2_commits_with_attempts(
        store: MetadataStore,
        pool: EnClientPool,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        max_attempts: usize,
    ) -> bool {
        let max_attempts = max_attempts.max(1);
        let replicas = match store.get_replicas_with_liveness(stream_id, epoch).await {
            Ok(r) => r,
            Err(e) => {
                log::warn!(
                    "seal phase 2 commit: get_replicas_with_liveness({}, {}) failed: {e}",
                    stream_id,
                    epoch
                );
                return false;
            }
        };

        let alive_addrs: Vec<String> = replicas
            .iter()
            .filter(|r| r.is_alive)
            .map(|r| r.node_addr.clone())
            .collect();

        if alive_addrs.is_empty() {
            // No live replicas remain from that epoch/incarnation — nothing left to commit.
            let _ = store
                .clear_extent_commit_pending(stream_id, extent_id)
                .await;
            return true;
        }

        let futs = alive_addrs.into_iter().map(|addr| {
            let pool = pool.clone();
            async move {
                for attempt in 0..max_attempts {
                    let frame = rpc::frame::Frame::new(
                        rpc::frame::VariableHeader::SealExtentNodeCommit {
                            request_id: pool.alloc_request_id(),
                            stream_id,
                            extent_id,
                            epoch,
                            start_offset,
                            end_offset,
                        },
                        None,
                    );
                    match pool.send_request(&addr, frame).await {
                        Ok(resp) if !resp.is_error_response() => {
                            log::debug!(
                                "seal phase 2 commit to {addr} succeeded (stream={}, extent={}, end_offset={})",
                                stream_id,
                                extent_id,
                                end_offset
                            );
                            return (addr, true);
                        }
                        Ok(resp) => {
                            log::warn!(
                                "seal phase 2 commit to {addr} returned error (attempt {}/{}): {}",
                                attempt + 1,
                                max_attempts,
                                resp.error_message()
                            );
                        }
                        Err(e) => {
                            log::warn!(
                                "seal phase 2 commit to {addr} failed (attempt {}/{}): {e}",
                                attempt + 1,
                                max_attempts
                            );
                        }
                    }
                    if attempt + 1 < max_attempts {
                        tokio::time::sleep(Duration::from_millis(100 * (1u64 << attempt))).await;
                    }
                }
                (addr, false)
            }
        });

        let results = future::join_all(futs).await;
        let failed_addrs: Vec<String> = results
            .into_iter()
            .filter_map(|(addr, ok)| (!ok).then_some(addr))
            .collect();

        // If the old Primary (at its original incarnation) did NOT confirm
        // Phase 2 Commit — either because it is already Dead/restarted (`!is_alive`)
        // or because all 3 Commit attempts failed — immediately trigger DR
        // `FlushExtent` on surviving replicas so sealed extents from `epoch`
        // flush right away instead of pinning S3 backpressure on the new Primary
        // for `flush_staleness_threshold_ms` (300s).
        let primary_commit_succeeded = replicas.iter().any(|r| {
            r.role == common::types::ROLE_PRIMARY
                && r.is_alive
                && !failed_addrs.contains(&r.node_addr)
        });
        if !primary_commit_succeeded
            && let Ok(Some(stream_row)) = store.get_stream(stream_id).await
            && stream_row.storage_class == StorageClass::S3
        {
            let extents_to_flush: Vec<(ExtentId, u64, u64)> = match store
                .get_immutable_extents_for_epoch(stream_id, epoch)
                .await
            {
                Ok(rows) => rows
                    .into_iter()
                    .map(|r| (r.extent_id, r.start_offset, r.end_offset))
                    .collect(),
                Err(_) => vec![(extent_id, start_offset, end_offset)],
            };
            for (eid, so, eo) in extents_to_flush {
                if eo > so {
                    for replica in &replicas {
                        if !replica.is_alive || failed_addrs.contains(&replica.node_addr) {
                            continue;
                        }
                        let pool = pool.clone();
                        let addr = replica.node_addr.clone();
                        tokio::spawn(async move {
                            let frame = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::FlushExtent {
                                    request_id: pool.alloc_request_id(),
                                    stream_id,
                                    extent_id: eid,
                                    epoch,
                                    start_offset: so,
                                    end_offset: eo,
                                },
                                None,
                            );
                            if let Err(e) = pool.send_request(&addr, frame).await {
                                log::warn!(
                                    "phase2_commit_fallback_dr: FlushExtent to {addr} failed: {e}"
                                );
                            }
                        });
                    }
                }
            }
        }

        if !failed_addrs.is_empty() {
            // Re-check liveness: if every failed replica is now Dead/restarted,
            // commit delivery to all surviving live replicas is complete.
            let still_alive_failed = match store.get_replicas_with_liveness(stream_id, epoch).await
            {
                Ok(latest) => failed_addrs
                    .iter()
                    .any(|addr| latest.iter().any(|r| r.node_addr == *addr && r.is_alive)),
                Err(_) => true,
            };
            if still_alive_failed {
                log::warn!(
                    "seal phase 2 commit still pending for stream={} extent={} epoch={} (unacked live replicas: {:?}); will retry",
                    stream_id,
                    extent_id,
                    epoch,
                    failed_addrs
                );
                return false;
            }
        }

        if let Err(e) = store
            .clear_extent_commit_pending(stream_id, extent_id)
            .await
        {
            log::warn!(
                "clear_extent_commit_pending failed for stream={} extent={}: {e}",
                stream_id,
                extent_id
            );
            return false;
        }
        true
    }

    /// Deliver Phase 2 `SealExtentNodeCommit` inline up to `inline_budget`,
    /// falling back to a detached background retry task if any live replica has
    /// not yet acknowledged within `inline_budget`.
    pub(crate) async fn deliver_seal_phase2_commits_bounded(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        inline_budget: Duration,
    ) {
        let store = self.store.clone();
        let pool = self.en_pool.clone();
        let completed = tokio::time::timeout(
            inline_budget,
            Self::deliver_seal_phase2_commits(
                store,
                pool,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            ),
        )
        .await
        .is_ok_and(|ok| ok);
        if !completed {
            self.spawn_seal_phase2_commits(
                &[],
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            );
        }
    }

    /// Spawn durable Phase 2 `SealExtentNodeCommit` delivery for a sealed extent.
    ///
    /// Runs inline retries and clears `extent.commit_pending = 0` once all live
    /// replicas acknowledge; any surviving failure stays `commit_pending = 1` and
    /// is automatically retried by [`repair_pending_seal_commits`].
    pub(crate) fn spawn_seal_phase2_commits(
        &self,
        _replicas: &[crate::metadata::StreamReplicaRow],
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
    ) {
        let store = self.store.clone();
        let pool = self.en_pool.clone();
        tokio::spawn(async move {
            Self::deliver_seal_phase2_commits(
                store,
                pool,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            )
            .await;
        });
    }

    /// Re-drive Phase 2 `SealExtentNodeCommit` for every extent with
    /// `commit_pending = 1` until all live replicas acknowledge (ISSUE5-001).
    ///
    /// Runs in bounded concurrent batches with a single attempt per tick (the
    /// heartbeat checker itself provides the retry cadence) so unreachable nodes
    /// never block or drift the heartbeat checker loop.
    /// Returns the number of extents whose pending commit completed.
    pub async fn repair_pending_seal_commits(&self) -> usize {
        const MAX_CONCURRENT_PHASE2_REPAIRS: usize = 16;
        let pending = match self.store.get_commit_pending_extents().await {
            Ok(list) => list,
            Err(e) => {
                warn!("repair_pending_seal_commits: query failed: {e}");
                return 0;
            }
        };
        if pending.is_empty() {
            return 0;
        }
        let mut completed = 0usize;
        for chunk in pending.chunks(MAX_CONCURRENT_PHASE2_REPAIRS) {
            let futs = chunk.iter().map(|ext| {
                Self::deliver_seal_phase2_commits_with_attempts(
                    self.store.clone(),
                    self.en_pool.clone(),
                    ext.stream_id,
                    ext.extent_id,
                    ext.epoch,
                    ext.start_offset,
                    ext.end_offset,
                    1,
                )
            });
            let results = future::join_all(futs).await;
            completed += results.into_iter().filter(|ok| *ok).count();
        }
        completed
    }
}

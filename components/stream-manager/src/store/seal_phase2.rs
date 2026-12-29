use std::time::Duration;

use common::types::{Epoch, ExtentId, StreamId};
use futures_util::future;

use super::{EnClientPool, StreamManagerStore};
use crate::metadata::{MetadataStore, SealedExtentSpan};

impl StreamManagerStore {
    /// Deliver Phase 2 `SealExtentNodeCommit` to every live replica of a sealed
    /// extent with up to `max_attempts` inline retries, marking the owning
    /// transition's Phase 2 axis `Committed` only once every still-live
    /// replica has acknowledged (ISSUE5-001).
    ///
    /// Returns `true` if commit delivery is complete (and Phase 2 committed).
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
            SealedExtentSpan {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            },
            3,
        )
        .await
    }

    pub(super) async fn deliver_seal_phase2_commits_with_attempts(
        store: MetadataStore,
        pool: EnClientPool,
        span: SealedExtentSpan,
        max_attempts: usize,
    ) -> bool {
        let SealedExtentSpan {
            stream_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
        } = span;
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
            return Self::complete_phase2_strict(&store, stream_id, extent_id).await;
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
            && stream_row.storage_class.uses_s3()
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

        Self::complete_phase2_strict(&store, stream_id, extent_id).await
    }

    /// CAS the owning transition's Phase 2 to `Committed`. A lost CAS is only
    /// success when no `Pending` owner remains (a concurrent delivery already
    /// committed it); a still-`Pending` row means this delivery did not
    /// record completion and must report failure so the sweep retries.
    async fn complete_phase2_strict(
        store: &MetadataStore,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> bool {
        match store.complete_phase2_for_extent(stream_id, extent_id).await {
            Ok(true) => true,
            Ok(false) => match store
                .get_pending_phase2_for_extent(stream_id, extent_id)
                .await
            {
                Ok(None) => {
                    log::debug!(
                        "seal phase 2 already committed for stream={} extent={}",
                        stream_id,
                        extent_id
                    );
                    true
                }
                Ok(Some(_)) => {
                    log::warn!(
                        "complete_phase2_for_extent CAS miss with Phase 2 still Pending for stream={} extent={}; will retry",
                        stream_id,
                        extent_id
                    );
                    false
                }
                Err(e) => {
                    log::warn!(
                        "complete_phase2_for_extent recheck failed for stream={} extent={}: {e}",
                        stream_id,
                        extent_id
                    );
                    false
                }
            },
            Err(e) => {
                log::warn!(
                    "complete_phase2_for_extent failed for stream={} extent={}: {e}",
                    stream_id,
                    extent_id
                );
                false
            }
        }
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
        if completed {
            self.metrics
                .epoch_transition_phase2_completed_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        } else {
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
    /// Runs inline retries and marks the owning transition's Phase 2 axis
    /// `Committed` once all live replicas acknowledge; any surviving failure
    /// leaves the transition `Pending` for the epoch reconciler sweep.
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
        let metrics = self.metrics.clone();
        tokio::spawn(async move {
            if Self::deliver_seal_phase2_commits(
                store,
                pool,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            )
            .await
            {
                metrics
                    .epoch_transition_phase2_completed_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
    }
}

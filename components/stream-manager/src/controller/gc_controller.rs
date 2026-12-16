//! Durability & metadata retention GC controller (`GcController`).
//!
//! Single responsibility:
//! 1. Scan for stale unflushed `Immutable` S3 extents past the staleness
//!    threshold and delegate flush to surviving replicas (`CARBON-016`).
//! 2. Periodically prune expired contiguous prefixes of `Flushed` (and
//!    `StorageClass::Memory` `Immutable`) extent metadata and orphaned
//!    historical `stream_replica` rows (`CARBON-015`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use log::{info, warn};

use crate::store::StreamManagerStore;

/// Metadata retention GC configuration for [`GcController`] (`CARBON-015`).
#[derive(Debug, Clone, Copy)]
pub struct MetadataGcConfig {
    /// Retention TTL in seconds (`0` disables metadata pruning).
    pub retention_secs: u64,
    /// Minimum interval between retention GC passes.
    pub interval: Duration,
    /// Maximum expired extent rows pruned per pass.
    pub batch_size: u32,
}

pub struct GcController;

impl GcController {
    /// Step 5: Run stale-flush delegation and periodic metadata retention GC.
    pub(crate) async fn reconcile_durability_and_gc(
        sm_store: &Arc<StreamManagerStore>,
        lease_lost: &Arc<AtomicBool>,
        flush_staleness_threshold_ms: u32,
        gc_config: MetadataGcConfig,
        last_gc_at: &mut Option<Instant>,
    ) {
        if lease_lost.load(Ordering::Acquire) {
            return;
        }
        sm_store
            .flush_stale_extents(flush_staleness_threshold_ms)
            .await;

        if lease_lost.load(Ordering::Acquire)
            || gc_config.retention_secs == 0
            || !last_gc_at.is_none_or(|t| t.elapsed() >= gc_config.interval)
        {
            return;
        }

        *last_gc_at = Some(Instant::now());
        let metrics = sm_store.metrics();
        match sm_store
            .store()
            .prune_expired_metadata(gc_config.retention_secs, gc_config.batch_size)
            .await
        {
            Ok(gc) => {
                if gc.extents_pruned > 0 || gc.replicas_pruned > 0 {
                    metrics
                        .gc_extents_pruned_total
                        .fetch_add(gc.extents_pruned, Ordering::Relaxed);
                    metrics
                        .gc_replicas_pruned_total
                        .fetch_add(gc.replicas_pruned, Ordering::Relaxed);
                    info!(
                        "gc controller: pruned {} extent(s) and {} orphaned replica(s) across {} stream(s)",
                        gc.extents_pruned, gc.replicas_pruned, gc.streams_trimmed
                    );
                }
            }
            Err(e) => {
                metrics.gc_runs_err_total.fetch_add(1, Ordering::Relaxed);
                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                warn!("gc controller: metadata retention GC error: {e}");
            }
        }
    }
}

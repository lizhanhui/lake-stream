//! Kubernetes-style controller manager for StreamManager.
//!
//! Coordinates single-responsibility reconciliation loops on the active Leader
//! StreamManager under one shared leadership lease / renewal guard:
//! - [`node_controller::NodeController`]: node liveness expiry (`Dead`) and
//!   declarative `Draining(Planned | Panic)` evacuation + peer S3 offload.
//! - [`stream_controller::StreamController`]: dead-replica failover, non-terminal
//!   `epoch_transition` sweeps (`Epoch(0)` placement, `Pending` activation,
//!   Phase 2 delivery), degraded-RF re-expansion, and `SealedOnly` reopening.
//! - [`gc_controller::GcController`]: stale S3 flush delegation (`CARBON-016`)
//!   and periodic metadata retention pruning (`CARBON-015`).

pub mod gc_controller;
pub mod node_controller;
pub(crate) mod schedule_controller;
pub mod stream_controller;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use log::{error, info, warn};
use tokio::sync::{broadcast, oneshot};

use self::gc_controller::GcController;
pub use self::gc_controller::MetadataGcConfig;
use self::node_controller::NodeController;
use self::stream_controller::StreamController;
use crate::metadata::NodeRow;
use crate::router::LeaderLeaseState;
use crate::store::StreamManagerStore;

/// Maximum number of streams reconciled concurrently per batch during a leader pass.
pub(crate) const MAX_CONCURRENT_FAILOVERS: usize = 16;

/// Shared per-pass cluster snapshot and probe cache threaded across sub-controllers
/// so a single tick never repeats `get_alive_nodes()` queries or TCP probes.
pub(crate) struct ReconcileContext<'a> {
    pub sm_store: &'a Arc<StreamManagerStore>,
    pub lease_lost: &'a Arc<AtomicBool>,
    pub alive_nodes: Vec<NodeRow>,
    pub probe_cache: tokio::sync::Mutex<HashMap<String, bool>>,
    backlog: AtomicBool,
}

impl<'a> ReconcileContext<'a> {
    pub async fn load(
        sm_store: &'a Arc<StreamManagerStore>,
        lease_lost: &'a Arc<AtomicBool>,
    ) -> Self {
        let alive_nodes = match sm_store.store().get_alive_nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                warn!("controller: get_alive_nodes failed: {e}");
                Vec::new()
            }
        };
        Self {
            sm_store,
            lease_lost,
            alive_nodes,
            probe_cache: tokio::sync::Mutex::new(HashMap::new()),
            backlog: AtomicBool::new(false),
        }
    }

    pub fn note_backlog(&self) {
        self.backlog.store(true, Ordering::Relaxed);
    }

    pub fn has_backlog(&self) -> bool {
        self.backlog.load(Ordering::Relaxed)
    }

    pub fn is_lease_lost(&self) -> bool {
        self.lease_lost.load(Ordering::Acquire)
    }

    pub fn cluster_alive_nodes(&self) -> usize {
        self.alive_nodes.len()
    }

    pub fn alive_by_addr(&self) -> HashMap<&str, &NodeRow> {
        self.alive_nodes
            .iter()
            .map(|n| (n.addr.as_str(), n))
            .collect()
    }
}

/// Configuration parameters for [`run_controller`].
#[derive(Debug, Clone)]
pub struct ControllerConfig {
    pub node_id: String,
    pub peer_addr: String,
    pub check_interval: Duration,
    pub lease_duration_secs: u32,
    pub flush_staleness_threshold_ms: u32,
    pub gc_config: MetadataGcConfig,
}

/// Main Leader controller loop managing SM leadership and invoking
/// [`NodeController`], [`StreamController`], and [`GcController`].
///
/// Wakes immediately on `StreamManagerStore::controller_wake()` (fired on
/// `CreateStream`, `Connect`, `Disconnect`, `IsolateNode`, `UnisolateNode`, and
/// follower forwarding leader hints), Raft leadership changes, periodic
/// `check_interval` ticks, or graceful shutdown.
pub async fn run_controller(
    sm_store: Arc<StreamManagerStore>,
    config: ControllerConfig,
    leader_lease: Arc<LeaderLeaseState>,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    let ControllerConfig {
        node_id,
        peer_addr,
        check_interval,
        lease_duration_secs,
        flush_staleness_threshold_ms,
        gc_config,
    } = config;
    use openraft::async_runtime::WatchReceiver;

    info!("SM controller started, interval={check_interval:?}");
    let mut is_leader = leader_lease.is_leader();
    let mut scheduler = schedule_controller::Worker::default();
    let mut last_gc_at: Option<Instant> = None;
    let mut reconcile_handle: Option<tokio::task::JoinHandle<()>> = None;
    let mut transition_handle: Option<tokio::task::JoinHandle<()>> = None;
    let wake = sm_store.controller_wake();
    let mut ticker = tokio::time::interval(check_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume the immediate first tick so iteration 1 runs right away and
    // subsequent ticks maintain a fixed cadence even if a pass takes work.
    ticker.tick().await;

    let mut raft_metrics_rx = sm_store
        .store()
        .raft_backend()
        .map(|rb| (rb.node_id(), rb.raft().metrics()));

    loop {
        let store = sm_store.store();
        let metrics = sm_store.metrics();

        if let Some(rb) = store.raft_backend() {
            let (term, applied) = rb.raft_term_and_applied();
            metrics.set_raft_state(term, applied);
            metrics.update_rocksdb_metrics_cache(rb.rocksdb_metrics_snapshot());
        }

        let attempt_started = Instant::now();
        let lease_result = if is_leader {
            store
                .renew_leadership(&node_id, &peer_addr, lease_duration_secs)
                .await
        } else {
            store
                .try_acquire_leadership(&node_id, &peer_addr, lease_duration_secs)
                .await
        };

        let became_leader = match lease_result {
            Ok(true) => {
                let gained = !is_leader;
                if gained {
                    info!("acquired SM leadership (node_id={node_id}, peer_addr={peer_addr})");
                }
                if store.is_raft() {
                    leader_lease.mark_raft_leader(true);
                } else {
                    leader_lease.mark_mysql_lease_acquired(attempt_started, lease_duration_secs);
                }
                is_leader = true;
                gained
            }
            Ok(false) => {
                if is_leader {
                    info!("lost SM leadership");
                }
                leader_lease.clear();
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                if let Some(handle) = transition_handle.take() {
                    handle.abort();
                }
                is_leader = false;
                false
            }
            Err(e) => {
                warn!("leadership lease operation failed: {e}");
                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                leader_lease.clear();
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                if let Some(handle) = transition_handle.take() {
                    handle.abort();
                }
                is_leader = false;
                false
            }
        };
        metrics.set_leader(is_leader);
        if !is_leader || became_leader {
            scheduler.stop(&sm_store);
        }

        if became_leader {
            sm_store.on_became_leader();
            if let Some(handle) = reconcile_handle.take() {
                handle.abort();
            }
            if let Some(handle) = transition_handle.take() {
                handle.abort();
            }
            let reconcile_sm = Arc::clone(&sm_store);
            let reconcile_lease = Arc::clone(&leader_lease);
            let is_raft = store.is_raft();
            reconcile_handle = Some(tokio::spawn(async move {
                reconcile_sm
                    .reconcile_on_startup_while(move || {
                        if is_raft {
                            reconcile_lease.is_leader()
                        } else {
                            reconcile_lease.has_valid_mysql_lease()
                        }
                    })
                    .await;
            }));
        }

        // Ensure the dedicated transition controller loop is running whenever we
        // hold leadership — including MySQL startup where `StreamManager::start`
        // already acquired the leadership lease before spawning `run_controller`.
        if is_leader && transition_handle.is_none() {
            transition_handle = Some(StreamController::spawn_transition_loop(
                Arc::clone(&sm_store),
                Arc::clone(&leader_lease),
                store.is_raft(),
                check_interval,
            ));
        }

        // Refresh cached cluster inventory for non-blocking OTLP metrics export.
        match store.get_inventory_metrics().await {
            Ok(inv) => metrics.update_inventory_cache(inv),
            Err(e) => {
                warn!("controller: inventory metrics query failed: {e}");
                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }

        // Only run controllers while holding leadership. Renew continuously across
        // the ENTIRE reconciliation pass and clear `leader_lease` immediately on
        // any renewal failure (ISSUE4-004).
        if is_leader {
            let lease_lost = Arc::new(AtomicBool::new(false));
            let (stop_renew_tx, mut stop_renew_rx) = oneshot::channel::<()>();
            let renew_store = store.clone();
            let renew_id = node_id.clone();
            let renew_peer = peer_addr.clone();
            let renew_flag = Arc::clone(&lease_lost);
            let renew_lease_state = Arc::clone(&leader_lease);
            let renew_metrics = Arc::clone(metrics);
            let renew_interval = Duration::from_millis(
                ((lease_duration_secs as u64).saturating_mul(1000) / 3).clamp(250, 3_000),
            );
            let renew_handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stop_renew_rx => break,
                        _ = tokio::time::sleep(renew_interval) => {
                            let t0 = Instant::now();
                            match renew_store
                                .renew_leadership(&renew_id, &renew_peer, lease_duration_secs)
                                .await
                            {
                                Ok(true) => {
                                    if !renew_store.is_raft() {
                                        renew_lease_state
                                            .mark_mysql_lease_acquired(t0, lease_duration_secs);
                                    }
                                }
                                Ok(false) => {
                                    renew_lease_state.clear();
                                    renew_metrics.set_leader(false);
                                    renew_flag.store(true, Ordering::Release);
                                    break;
                                }
                                Err(e) => {
                                    warn!("controller: background lease renewal failed: {e}");
                                    renew_lease_state.clear();
                                    renew_metrics.set_leader(false);
                                    renew_flag.store(true, Ordering::Release);
                                    break;
                                }
                            }
                        }
                    }
                }
            });

            let pass_result = reconcile_once_fenced(&sm_store, &lease_lost).await;
            let mut still_leader = !lease_lost.load(Ordering::Acquire);

            match pass_result {
                Ok((
                    dead_count,
                    recovered_count,
                    repaired_count,
                    has_backlog,
                    pass_still_leader,
                )) => {
                    still_leader = still_leader && pass_still_leader;
                    if !still_leader {
                        warn!(
                            "lost SM leadership mid-reconciliation pass; aborting remaining work"
                        );
                    } else {
                        if dead_count > 0 || recovered_count > 0 || repaired_count > 0 {
                            info!(
                                "controller pass: marked {dead_count} dead node(s), \
                                 reconciled {recovered_count} stream(s), repaired {repaired_count} transition(s)"
                            );
                        }
                        GcController::reconcile_durability_and_gc(
                            &sm_store,
                            &lease_lost,
                            flush_staleness_threshold_ms,
                            gc_config,
                            &mut last_gc_at,
                        )
                        .await;
                        if !lease_lost.load(Ordering::Acquire) {
                            let quiet = !has_backlog
                                && dead_count == 0
                                && recovered_count == 0
                                && repaired_count == 0
                                && reconcile_handle.as_ref().is_none_or(|t| t.is_finished());
                            scheduler.tick(
                                &sm_store,
                                &node_id,
                                Arc::clone(&leader_lease),
                                store.is_raft(),
                                quiet,
                            );
                        }
                    }
                }
                Err(e) => {
                    metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                    error!("controller reconciliation error: {e}");
                }
            }

            let _ = stop_renew_tx.send(());
            let _ = renew_handle.await;

            if lease_lost.load(Ordering::Acquire) || !still_leader {
                scheduler.stop(&sm_store);
                is_leader = false;
                leader_lease.clear();
                metrics.set_leader(false);
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                if let Some(handle) = transition_handle.take() {
                    handle.abort();
                }
            }
        }

        // Wait for next check interval, an urgent event wake-up, a Raft leadership
        // change, or shutdown signal.
        let raft_leader_changed = async {
            match &mut raft_metrics_rx {
                Some((my_id, rx)) => loop {
                    if rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                    let m = rx.borrow_watched().clone();
                    metrics
                        .set_raft_state(m.current_term, m.last_applied.map_or(0, |id| id.index()));
                    let now_leader = m.current_leader == Some(*my_id);
                    if now_leader != is_leader {
                        break;
                    }
                },
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            _ = ticker.tick() => {}
            _ = wake.notified() => {}
            _ = raft_leader_changed => {}
            _ = shutdown_rx.recv() => {
                info!("SM controller received shutdown signal");
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                if let Some(handle) = transition_handle.take() {
                    handle.abort();
                }
                if is_leader {
                    leader_lease.clear();
                    metrics.set_leader(false);
                    if let Err(e) = sm_store.store().release_leadership(&node_id).await {
                        warn!("failed to release leadership on shutdown: {e}");
                    }
                }
                break;
            }
        }
    }

    info!("SM controller stopped");
}

/// Run one leader reconciliation pass without mid-pass lease renewal (test helper).
///
/// Returns `(dead_nodes_marked, streams_reconciled, transitions_repaired)`.
pub async fn reconcile_once(
    sm_store: &Arc<StreamManagerStore>,
) -> Result<(usize, usize, usize), common::errors::StorageError> {
    let (dead, recovered, repaired, _) = reconcile_once_with_lease(sm_store, None).await?;
    Ok((dead, recovered, repaired))
}

/// Run one leader reconciliation pass with bounded concurrency and continuous
/// background leadership lease renewal across the ENTIRE pass (ISSUE3-003 / ISSUE4-004).
///
/// Returns `(dead_nodes_marked, streams_reconciled, transitions_repaired, still_leader)`.
pub async fn reconcile_once_with_lease(
    sm_store: &Arc<StreamManagerStore>,
    leader_lease: Option<(&str, &str, u32)>,
) -> Result<(usize, usize, usize, bool), common::errors::StorageError> {
    let lease_lost = Arc::new(AtomicBool::new(false));
    let mut stop_renew_tx: Option<oneshot::Sender<()>> = None;
    let mut renew_handle: Option<tokio::task::JoinHandle<()>> = None;

    if let Some((leader_id, peer_addr, lease_secs)) = leader_lease {
        let (tx, mut rx) = oneshot::channel::<()>();
        let renew_store = sm_store.store().clone();
        let renew_id = leader_id.to_string();
        let renew_peer = peer_addr.to_string();
        let renew_flag = Arc::clone(&lease_lost);
        let interval =
            Duration::from_millis(((lease_secs as u64).saturating_mul(1000) / 3).clamp(250, 3_000));
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    _ = tokio::time::sleep(interval) => {
                        match renew_store
                            .renew_leadership(&renew_id, &renew_peer, lease_secs)
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => {
                                renew_flag.store(true, Ordering::Release);
                                break;
                            }
                            Err(e) => {
                                warn!("controller: background lease renewal failed: {e}");
                                renew_flag.store(true, Ordering::Release);
                                break;
                            }
                        }
                    }
                }
            }
        });
        stop_renew_tx = Some(tx);
        renew_handle = Some(handle);
    }

    let res = reconcile_once_fenced(sm_store, &lease_lost).await;

    if let Some(tx) = stop_renew_tx {
        let _ = tx.send(());
    }
    if let Some(handle) = renew_handle {
        let _ = handle.await;
    }

    res.map(|(dead, recovered, repaired, _backlog, still_leader)| {
        (dead, recovered, repaired, still_leader)
    })
}

async fn reconcile_once_fenced(
    sm_store: &Arc<StreamManagerStore>,
    lease_lost: &Arc<AtomicBool>,
) -> Result<(usize, usize, usize, bool, bool), common::errors::StorageError> {
    if lease_lost.load(Ordering::Acquire) {
        return Ok((0, 0, 0, false, false));
    }

    // 1. Node liveness: fence expired nodes to Dead before any placement runs.
    let dead_count = NodeController::reconcile_liveness(sm_store, lease_lost).await?;
    if lease_lost.load(Ordering::Acquire) {
        return Ok((dead_count, 0, 0, dead_count > 0, false));
    }

    // Load shared cluster Alive snapshot and reachability cache once for the pass.
    let ctx = ReconcileContext::load(sm_store, lease_lost).await;

    // 2. Stream failures & non-terminal epoch transitions (including Epoch(0) creation).
    let (failure_recovered, repaired_count) =
        StreamController::reconcile_failures_and_transitions(&ctx).await?;
    if ctx.is_lease_lost() {
        return Ok((dead_count, failure_recovered, repaired_count, true, false));
    }

    // 3. Node drains: Planned evacuation, Panic SealedOnly, and peer S3 offload.
    let drain_recovered = NodeController::reconcile_drains(&ctx).await?;
    if ctx.is_lease_lost() {
        return Ok((
            dead_count,
            failure_recovered + drain_recovered,
            repaired_count,
            true,
            false,
        ));
    }

    // 4. Stream capacity convergence: degraded-RF re-expansion and SealedOnly reopening.
    // Reload Alive nodes after Steps 2–3 so nodes that transitioned to Draining/Dead
    // during drain evacuation are never mistaken for Alive re-expansion candidates.
    let cap_ctx = ReconcileContext::load(sm_store, lease_lost).await;
    let capacity_recovered = StreamController::reconcile_capacity(&cap_ctx).await?;

    let has_backlog = ctx.has_backlog() || cap_ctx.has_backlog();
    Ok((
        dead_count,
        failure_recovered + drain_recovered + capacity_recovered,
        repaired_count,
        has_backlog,
        !ctx.is_lease_lost(),
    ))
}

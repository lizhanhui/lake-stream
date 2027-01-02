//! Async MQTT route hydration, nonce-bound proof verification, chunked mesh snapshot repair,
//! strict sequenced-delta state machine, and dead-peer PS-KV cleanup coordination.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use log::{debug, info, warn};
use parking_lot::Mutex;
use partition_client::broker::Peer;
use tokio::sync::{Notify, oneshot, watch};

use crate::BrokerContext;
use crate::mesh::{MeshMsg, SharedRouteWeight};
use crate::sub_router::{EMPTY_ROUTE_DIGEST, compute_routes_crc32};

const PROOF_TIMEOUT: Duration = Duration::from_millis(600);
const SNAPSHOT_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const HYDRATION_RETRY_DELAY: Duration = Duration::from_millis(100);
/// Target chunk payload budget (far below `MAX_MESH_FRAME_BYTES = 32 MiB`).
const SNAPSHOT_CHUNK_MAX_BYTES: usize = 512 * 1024;

/// Authoritative point-in-time snapshot captured under the owning broker's `LocalSubTrie` lock.
#[derive(Debug, Clone)]
pub struct LocalRouteSnapshot {
    pub seq: u64,
    pub crc32: u32,
    pub filters: Vec<String>,
    pub shared: Vec<(String, String, u32)>,
}

/// Callback registered by `protocol-mqtt`'s `LocalSubTrie` so `BrokerContext`'s mesh control loop
/// can sample exact `(seq, crc32)` proofs and full snapshots under the owner's mutation lock.
pub trait LocalRouteOwner: Send + Sync {
    /// Capture `(seq, crc32)` under the owner lock and reset `requester_broker_id`'s sequenced
    /// FIFO at `seq` so post-`seq` deltas stream cleanly if the requester needs repair.
    fn capture_proof(&self, requester_broker_id: i32) -> (u64, u32);

    /// Capture a consistent `(seq, crc32, filters, shared)` snapshot under the owner lock and
    /// atomically reset `requester_broker_id`'s sequenced FIFO at `seq`.
    fn capture_snapshot(&self, requester_broker_id: i32) -> LocalRouteSnapshot;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerSyncState {
    Unknown,
    Ready { applied_seq: u64 },
    NeedsResync { target_seq: u64 },
}

#[derive(Debug, Clone, Copy)]
struct RouteProofReply {
    broker_id: i32,
    incarnation_id: u64,
    seq: u64,
    crc32: u32,
}

struct ChunkAssembler {
    seq: u64,
    crc32: u32,
    total_chunks: u32,
    received: HashMap<u32, (Vec<String>, Vec<SharedRouteWeight>)>,
}

/// Per-broker coordinator for MQTT route admission, sequenced delta application, snapshot repair,
/// and startup hydration.
pub struct RouteSyncCoordinator {
    admission_open: AtomicBool,
    admission_notify: Notify,
    peers: Mutex<HashMap<(i32, u64), PeerSyncState>>,
    pending_proofs: Mutex<HashMap<u64, oneshot::Sender<RouteProofReply>>>,
    pending_snapshots: Mutex<HashMap<(i32, u64, u64), ChunkAssembler>>,
    peer_ready_notify: Notify,
    next_nonce: AtomicU64,
    next_snapshot_id: AtomicU64,
    local_owner: OnceLock<Arc<dyn LocalRouteOwner>>,
}

impl Default for RouteSyncCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

impl RouteSyncCoordinator {
    pub fn new() -> Self {
        Self {
            admission_open: AtomicBool::new(false),
            admission_notify: Notify::new(),
            peers: Mutex::new(HashMap::new()),
            pending_proofs: Mutex::new(HashMap::new()),
            pending_snapshots: Mutex::new(HashMap::new()),
            peer_ready_notify: Notify::new(),
            next_nonce: AtomicU64::new(1),
            next_snapshot_id: AtomicU64::new(1),
            local_owner: OnceLock::new(),
        }
    }

    pub fn register_local_owner(&self, owner: Arc<dyn LocalRouteOwner>) {
        let _ = self.local_owner.set(owner);
    }

    pub fn is_admission_open(&self) -> bool {
        self.admission_open.load(Ordering::Acquire)
    }

    pub fn open_admission(&self) {
        if !self.admission_open.swap(true, Ordering::AcqRel) {
            self.admission_notify.notify_waiters();
        }
    }

    pub async fn wait_admission(&self, timeout: Duration) -> bool {
        if self.is_admission_open() {
            return true;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.admission_notify.notified();
            if self.is_admission_open() {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.is_admission_open();
            }
        }
    }

    pub fn mark_local_ready(&self, broker_id: i32, incarnation_id: u64) {
        self.peers.lock().insert(
            (broker_id, incarnation_id),
            PeerSyncState::Ready { applied_seq: 0 },
        );
    }

    pub fn remove_peer(&self, broker_id: i32, incarnation_id: u64) {
        self.peers.lock().remove(&(broker_id, incarnation_id));
        self.pending_snapshots
            .lock()
            .retain(|&(b, inc, _), _| !(b == broker_id && inc == incarnation_id));
    }

    /// Handle an incoming sequenced `SubRouteDelta` from a peer.
    pub fn on_sub_route_delta(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        added: &[String],
        removed: &[String],
    ) {
        if broker_id == ctx.registry.local().broker_id {
            return;
        }
        if seq == 0 {
            // Legacy/unsequenced fallback: apply directly if ready.
            ctx.sub_router
                .apply_delta(broker_id, incarnation_id, added, removed);
            return;
        }
        let need_repair = {
            let mut map = self.peers.lock();
            let entry = map
                .entry((broker_id, incarnation_id))
                .or_insert(PeerSyncState::Unknown);
            match *entry {
                PeerSyncState::Ready { applied_seq } => {
                    if seq <= applied_seq {
                        false
                    } else if seq == applied_seq + 1 {
                        ctx.sub_router
                            .apply_delta(broker_id, incarnation_id, added, removed);
                        *entry = PeerSyncState::Ready { applied_seq: seq };
                        false
                    } else {
                        *entry = PeerSyncState::NeedsResync { target_seq: seq };
                        true
                    }
                }
                PeerSyncState::Unknown if seq == 1 => {
                    ctx.sub_router
                        .apply_delta(broker_id, incarnation_id, added, removed);
                    *entry = PeerSyncState::Ready { applied_seq: 1 };
                    self.peer_ready_notify.notify_waiters();
                    false
                }
                PeerSyncState::Unknown => {
                    *entry = PeerSyncState::NeedsResync { target_seq: seq };
                    true
                }
                PeerSyncState::NeedsResync { target_seq } => {
                    if seq > target_seq {
                        *entry = PeerSyncState::NeedsResync { target_seq: seq };
                    }
                    false
                }
            }
        };
        if need_repair {
            self.request_owner_snapshot(ctx, broker_id, incarnation_id);
        }
    }

    /// Handle an incoming sequenced `SharedRouteUpdate` from a peer.
    #[allow(clippy::too_many_arguments)]
    pub fn on_shared_route_update(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        share_group: &str,
        filter: &str,
        local_members: u32,
    ) {
        if broker_id == ctx.registry.local().broker_id {
            return;
        }
        if seq == 0 {
            ctx.sub_router.update_shared_weight(
                broker_id,
                incarnation_id,
                share_group,
                filter,
                local_members,
            );
            return;
        }
        let need_repair = {
            let mut map = self.peers.lock();
            let entry = map
                .entry((broker_id, incarnation_id))
                .or_insert(PeerSyncState::Unknown);
            match *entry {
                PeerSyncState::Ready { applied_seq } => {
                    if seq <= applied_seq {
                        false
                    } else if seq == applied_seq + 1 {
                        ctx.sub_router.update_shared_weight(
                            broker_id,
                            incarnation_id,
                            share_group,
                            filter,
                            local_members,
                        );
                        *entry = PeerSyncState::Ready { applied_seq: seq };
                        false
                    } else {
                        *entry = PeerSyncState::NeedsResync { target_seq: seq };
                        true
                    }
                }
                PeerSyncState::Unknown if seq == 1 => {
                    ctx.sub_router.update_shared_weight(
                        broker_id,
                        incarnation_id,
                        share_group,
                        filter,
                        local_members,
                    );
                    *entry = PeerSyncState::Ready { applied_seq: 1 };
                    self.peer_ready_notify.notify_waiters();
                    false
                }
                PeerSyncState::Unknown => {
                    *entry = PeerSyncState::NeedsResync { target_seq: seq };
                    true
                }
                PeerSyncState::NeedsResync { target_seq } => {
                    if seq > target_seq {
                        *entry = PeerSyncState::NeedsResync { target_seq: seq };
                    }
                    false
                }
            }
        };
        if need_repair {
            self.request_owner_snapshot(ctx, broker_id, incarnation_id);
        }
    }

    pub fn on_route_needs_resync(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        highest_seq: u64,
    ) {
        if broker_id == ctx.registry.local().broker_id {
            return;
        }
        {
            let mut map = self.peers.lock();
            let entry = map
                .entry((broker_id, incarnation_id))
                .or_insert(PeerSyncState::Unknown);
            let already_covered = matches!(
                *entry,
                PeerSyncState::Ready { applied_seq } if applied_seq >= highest_seq
            );
            if already_covered {
                return;
            }
            *entry = PeerSyncState::NeedsResync {
                target_seq: highest_seq,
            };
        }
        self.request_owner_snapshot(ctx, broker_id, incarnation_id);
    }

    /// Reconcile a periodic `SubRouteDigest`: verify local `(applied_seq, crc32)`, check PS-KV
    /// checkpoint if mismatched, and fall back to requesting an authoritative owner snapshot.
    pub async fn on_sub_route_digest(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        crc32: u32,
    ) {
        if broker_id == ctx.registry.local().broker_id {
            return;
        }
        let local_crc = ctx
            .sub_router
            .broker_route_digest(broker_id, incarnation_id);
        let state = self.peers.lock().get(&(broker_id, incarnation_id)).copied();
        if let Some(PeerSyncState::Ready { applied_seq }) = state {
            if applied_seq > seq {
                // Local state is already ahead of a slightly older periodic digest.
                return;
            }
            if applied_seq == seq && local_crc == crc32 {
                return;
            }
        }
        if let Ok(Some(snap)) = ctx
            .route_store
            .read_routes(Peer {
                broker_id,
                incarnation_id,
            })
            .await
            && snap.checkpoint_seq >= seq
            && (snap.checkpoint_seq > seq
                || compute_routes_crc32(&snap.ordinary, &snap.shared) == crc32)
        {
            self.install_verified_snapshot(
                ctx,
                broker_id,
                incarnation_id,
                snap.checkpoint_seq,
                &snap.ordinary,
                &snap.shared,
            );
            return;
        }
        self.request_owner_snapshot(ctx, broker_id, incarnation_id);
    }

    pub async fn on_route_proof_request(
        &self,
        ctx: &BrokerContext,
        requester_broker_id: i32,
        target_broker_id: i32,
        target_incarnation_id: u64,
        nonce: u64,
    ) {
        let local = ctx.registry.local();
        if target_broker_id != local.broker_id || target_incarnation_id != local.incarnation_id {
            return;
        }
        if requester_broker_id != local.broker_id
            && ctx.registry.find_broker(requester_broker_id).is_none()
        {
            let _ = ctx.registry.refresh_now().await;
        }
        let (seq, crc32) = match self.local_owner.get() {
            Some(owner) => owner.capture_proof(requester_broker_id),
            None => (0, EMPTY_ROUTE_DIGEST),
        };
        ctx.mesh.send_to_broker(
            requester_broker_id,
            &MeshMsg::RouteProof {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                nonce,
                seq,
                crc32,
            },
        );
    }

    pub fn on_route_proof(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        nonce: u64,
        seq: u64,
        crc32: u32,
    ) {
        if let Some(tx) = self.pending_proofs.lock().remove(&nonce) {
            let _ = tx.send(RouteProofReply {
                broker_id,
                incarnation_id,
                seq,
                crc32,
            });
        }
    }

    pub async fn on_snapshot_request(
        &self,
        ctx: &BrokerContext,
        requester_broker_id: i32,
        target_broker_id: i32,
        target_incarnation_id: u64,
    ) {
        let local = ctx.registry.local();
        if target_broker_id != local.broker_id || target_incarnation_id != local.incarnation_id {
            return;
        }
        if requester_broker_id != local.broker_id
            && ctx.registry.find_broker(requester_broker_id).is_none()
        {
            let _ = ctx.registry.refresh_now().await;
        }
        let snap = match self.local_owner.get() {
            Some(owner) => owner.capture_snapshot(requester_broker_id),
            None => LocalRouteSnapshot {
                seq: 0,
                crc32: EMPTY_ROUTE_DIGEST,
                filters: Vec::new(),
                shared: Vec::new(),
            },
        };
        let snapshot_id = self.next_snapshot_id.fetch_add(1, Ordering::Relaxed);
        let chunks = build_snapshot_chunks(
            local.broker_id,
            local.incarnation_id,
            snapshot_id,
            &snap,
            SNAPSHOT_CHUNK_MAX_BYTES,
        );
        for chunk in &chunks {
            ctx.mesh.send_to_broker(requester_broker_id, chunk);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn on_snapshot_chunk(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        snapshot_id: u64,
        seq: u64,
        ordinal: u32,
        total_chunks: u32,
        crc32: u32,
        filters: Vec<String>,
        shared: Vec<SharedRouteWeight>,
    ) {
        if total_chunks == 0 || ordinal >= total_chunks {
            return;
        }
        let assembled = {
            let mut map = self.pending_snapshots.lock();
            let key = (broker_id, incarnation_id, snapshot_id);
            let entry = map.entry(key).or_insert_with(|| ChunkAssembler {
                seq,
                crc32,
                total_chunks,
                received: HashMap::new(),
            });
            if entry.total_chunks != total_chunks || entry.seq != seq || entry.crc32 != crc32 {
                map.remove(&key);
                return;
            }
            entry.received.insert(ordinal, (filters, shared));
            if entry.received.len() == total_chunks as usize {
                map.remove(&key)
            } else {
                None
            }
        };

        let Some(done) = assembled else {
            return;
        };

        let mut all_filters = Vec::new();
        let mut all_shared = Vec::new();
        for ord in 0..done.total_chunks {
            if let Some((f, s)) = done.received.get(&ord) {
                all_filters.extend(f.iter().cloned());
                all_shared.extend(
                    s.iter()
                        .map(|w| (w.share_group.clone(), w.filter.clone(), w.local_members)),
                );
            }
        }
        let computed = compute_routes_crc32(&all_filters, &all_shared);
        if computed != done.crc32 {
            warn!(
                "discarding corrupted route snapshot from broker {broker_id} inc {incarnation_id}: expected crc {:#x}, got {:#x}",
                done.crc32, computed
            );
            return;
        }
        self.install_verified_snapshot(
            ctx,
            broker_id,
            incarnation_id,
            done.seq,
            &all_filters,
            &all_shared,
        );
    }

    /// Legacy single-frame `SubRouteSnapshot` fallback (keeps compatibility with older helpers).
    pub fn on_legacy_snapshot(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        filters: &[String],
    ) {
        self.install_verified_snapshot(ctx, broker_id, incarnation_id, seq, filters, &[]);
    }

    fn install_verified_snapshot(
        &self,
        ctx: &BrokerContext,
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        filters: &[String],
        shared: &[(String, String, u32)],
    ) {
        let installed = {
            let mut map = self.peers.lock();
            let entry = map
                .entry((broker_id, incarnation_id))
                .or_insert(PeerSyncState::Unknown);
            match *entry {
                PeerSyncState::Ready { applied_seq } if applied_seq > seq => false,
                _ => {
                    ctx.sub_router
                        .set_live_incarnation(broker_id, incarnation_id);
                    ctx.sub_router.replace_broker_all_routes(
                        broker_id,
                        incarnation_id,
                        filters,
                        shared,
                    );
                    *entry = PeerSyncState::Ready { applied_seq: seq };
                    true
                }
            }
        };
        if installed {
            self.peer_ready_notify.notify_waiters();
            ctx.mesh.send_to_broker(
                broker_id,
                &MeshMsg::RouteRepairAck {
                    requester_broker_id: ctx.registry.local().broker_id,
                    target_broker_id: broker_id,
                    target_incarnation_id: incarnation_id,
                    applied_seq: seq,
                },
            );
        }
    }

    fn request_owner_snapshot(&self, ctx: &BrokerContext, broker_id: i32, incarnation_id: u64) {
        ctx.mesh.send_to_broker(
            broker_id,
            &MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id: ctx.registry.local().broker_id,
                target_broker_id: broker_id,
                target_incarnation_id: incarnation_id,
            },
        );
    }

    async fn fetch_owner_proof(
        &self,
        ctx: &BrokerContext,
        peer_broker_id: i32,
        peer_incarnation_id: u64,
    ) -> Option<RouteProofReply> {
        let nonce = self.next_nonce.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending_proofs.lock().insert(nonce, tx);
        ctx.mesh.send_to_broker(
            peer_broker_id,
            &MeshMsg::RouteProofRequest {
                requester_broker_id: ctx.registry.local().broker_id,
                target_broker_id: peer_broker_id,
                target_incarnation_id: peer_incarnation_id,
                nonce,
            },
        );
        match tokio::time::timeout(PROOF_TIMEOUT, rx).await {
            Ok(Ok(reply))
                if reply.broker_id == peer_broker_id
                    && reply.incarnation_id == peer_incarnation_id =>
            {
                Some(reply)
            }
            _ => {
                self.pending_proofs.lock().remove(&nonce);
                None
            }
        }
    }

    fn is_peer_ready_at(&self, broker_id: i32, incarnation_id: u64, min_seq: u64) -> bool {
        matches!(
            self.peers.lock().get(&(broker_id, incarnation_id)),
            Some(PeerSyncState::Ready { applied_seq }) if *applied_seq >= min_seq
        )
    }

    async fn wait_peer_ready_at(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        min_seq: u64,
        timeout: Duration,
    ) -> bool {
        if self.is_peer_ready_at(broker_id, incarnation_id, min_seq) {
            return true;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.peer_ready_notify.notified();
            if self.is_peer_ready_at(broker_id, incarnation_id, min_seq) {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.is_peer_ready_at(broker_id, incarnation_id, min_seq);
            }
        }
    }

    /// Background startup hydration: verify all live remote MQTT peers via nonce-bound proof,
    /// PS-KV checkpoint (verified against proof), or chunked owner snapshot before opening route
    /// admission.
    pub async fn run_startup_hydration(
        &self,
        ctx: &BrokerContext,
        mut shutdown_rx: watch::Receiver<bool>,
    ) {
        let local = ctx.registry.local();
        self.mark_local_ready(local.broker_id, local.incarnation_id);

        if self.is_admission_open() {
            return;
        }

        let mut verified: HashSet<(i32, u64)> = HashSet::new();
        verified.insert((local.broker_id, local.incarnation_id));

        loop {
            if *shutdown_rx.borrow() {
                return;
            }
            let live_peers = ctx.registry.live_brokers();
            let pending_mqtt_peers: Vec<(i32, u64)> = live_peers
                .iter()
                .filter(|p| {
                    p.broker_id != local.broker_id
                        && p.mqtt_port != 0
                        && !verified.contains(&(p.broker_id, p.incarnation_id))
                })
                .map(|p| (p.broker_id, p.incarnation_id))
                .collect();

            if pending_mqtt_peers.is_empty() {
                self.open_admission();
                info!(
                    "broker {} MQTT route admission opened ({} peer(s) verified)",
                    local.broker_id,
                    verified.len().saturating_sub(1)
                );
                return;
            }

            let mut all_ok = true;
            for (peer_id, peer_inc) in pending_mqtt_peers {
                if *shutdown_rx.borrow() {
                    return;
                }
                ctx.sub_router.set_live_incarnation(peer_id, peer_inc);

                // Step 1: Request fresh nonce-bound proof from live MQTT owner.
                let Some(proof) = self.fetch_owner_proof(ctx, peer_id, peer_inc).await else {
                    all_ok = false;
                    let _ = ctx.registry.refresh_now().await;
                    continue;
                };

                // Fast path: empty owner with seq == 0 & crc32 == 0 requires ZERO PS-KV reads!
                if proof.seq == 0 && proof.crc32 == EMPTY_ROUTE_DIGEST {
                    self.install_verified_snapshot(ctx, peer_id, peer_inc, 0, &[], &[]);
                    verified.insert((peer_id, peer_inc));
                    continue;
                }

                // Already ready at or ahead of proof (e.g., via live sequenced deltas)?
                if self.is_peer_ready_at(peer_id, peer_inc, proof.seq) {
                    let local_crc = ctx.sub_router.broker_route_digest(peer_id, peer_inc);
                    if local_crc == proof.crc32 {
                        verified.insert((peer_id, peer_inc));
                        continue;
                    }
                }

                // Step 2: Try PS-KV checkpoint verified against owner proof.
                if let Ok(Some(snap)) = ctx
                    .route_store
                    .read_routes(Peer {
                        broker_id: peer_id,
                        incarnation_id: peer_inc,
                    })
                    .await
                    && snap.checkpoint_seq >= proof.seq
                    && (snap.checkpoint_seq > proof.seq
                        || compute_routes_crc32(&snap.ordinary, &snap.shared) == proof.crc32)
                {
                    self.install_verified_snapshot(
                        ctx,
                        peer_id,
                        peer_inc,
                        snap.checkpoint_seq,
                        &snap.ordinary,
                        &snap.shared,
                    );
                    verified.insert((peer_id, peer_inc));
                    continue;
                }

                // Step 3: PS-KV checkpoint lagging/missing/unavailable -> fetch chunked owner snapshot.
                self.request_owner_snapshot(ctx, peer_id, peer_inc);
                if self
                    .wait_peer_ready_at(peer_id, peer_inc, proof.seq, SNAPSHOT_WAIT_TIMEOUT)
                    .await
                {
                    verified.insert((peer_id, peer_inc));
                } else {
                    all_ok = false;
                    let _ = ctx.registry.refresh_now().await;
                }
            }

            if !all_ok {
                tokio::select! {
                    _ = tokio::time::sleep(HYDRATION_RETRY_DELAY) => {}
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            return;
                        }
                    }
                }
            }
        }
    }
}

/// Partition a [`LocalRouteSnapshot`] into one or more [`MeshMsg::SubRouteSnapshotChunk`] frames
/// whose encoded sizes stay safely under `max_chunk_bytes` (and far below `MAX_MESH_FRAME_BYTES`).
pub fn build_snapshot_chunks(
    broker_id: i32,
    incarnation_id: u64,
    snapshot_id: u64,
    snap: &LocalRouteSnapshot,
    max_chunk_bytes: usize,
) -> Vec<MeshMsg> {
    let budget = max_chunk_bytes.max(1024);
    let mut parts: Vec<(Vec<String>, Vec<SharedRouteWeight>)> = Vec::new();
    let mut cur_filters = Vec::new();
    let mut cur_shared = Vec::new();
    let mut cur_bytes = 0usize;

    for f in &snap.filters {
        let cost = 2 + f.len();
        if (!cur_filters.is_empty() || !cur_shared.is_empty()) && cur_bytes + cost > budget {
            parts.push((
                std::mem::take(&mut cur_filters),
                std::mem::take(&mut cur_shared),
            ));
            cur_bytes = 0;
        }
        cur_filters.push(f.clone());
        cur_bytes += cost;
    }
    for (g, f, m) in &snap.shared {
        let cost = 2 + g.len() + 2 + f.len() + 4;
        if (!cur_filters.is_empty() || !cur_shared.is_empty()) && cur_bytes + cost > budget {
            parts.push((
                std::mem::take(&mut cur_filters),
                std::mem::take(&mut cur_shared),
            ));
            cur_bytes = 0;
        }
        cur_shared.push(SharedRouteWeight {
            share_group: g.clone(),
            filter: f.clone(),
            local_members: *m,
        });
        cur_bytes += cost;
    }
    if parts.is_empty() || !cur_filters.is_empty() || !cur_shared.is_empty() {
        parts.push((cur_filters, cur_shared));
    }

    let total_chunks = parts.len() as u32;
    parts
        .into_iter()
        .enumerate()
        .map(
            |(ordinal, (filters, shared))| MeshMsg::SubRouteSnapshotChunk {
                broker_id,
                incarnation_id,
                snapshot_id,
                seq: snap.seq,
                ordinal: ordinal as u32,
                total_chunks,
                crc32: snap.crc32,
                filters,
                shared,
            },
        )
        .collect()
}

/// Drain PM `ListPendingRouteCleanups`, close & purge each dead incarnation's PS-KV bucket, and
/// commit `RecordRoutesCleared` back to PM.
pub async fn run_pending_route_cleanups(ctx: &BrokerContext) {
    if !ctx.registry.ever_served_mqtt() || !ctx.registry.is_controller() {
        return;
    }
    let items = match ctx.store.list_pending_route_cleanups().await {
        Ok(items) => items,
        Err(e) => {
            debug!("failed to list pending MQTT route cleanups: {e}");
            return;
        }
    };
    for item in items {
        ctx.sub_router
            .remove_broker_incarnation(item.peer.broker_id, item.peer.incarnation_id);
        match ctx.route_store.cleanup_dead_peer(item.peer).await {
            Ok(()) => {
                if let Err(e) = ctx
                    .store
                    .record_routes_cleared(item.peer, item.died_at_ms)
                    .await
                {
                    debug!(
                        "failed to record MQTT routes cleared for broker {} inc {}: {e}",
                        item.peer.broker_id, item.peer.incarnation_id
                    );
                }
            }
            Err(e) => {
                debug!(
                    "failed to purge PS-KV MQTT routes for dead broker {} inc {} (will retry): {e}",
                    item.peer.broker_id, item.peer.incarnation_id
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_chunking_splits_large_sets_deterministically() {
        let snap = LocalRouteSnapshot {
            seq: 42,
            crc32: 0x1234_5678,
            filters: (0..200)
                .map(|i| format!("sensors/rack-{i:04}/temp"))
                .collect(),
            shared: (0..50)
                .map(|i| ("workers".to_string(), format!("jobs/{i:03}/#"), i + 1))
                .collect(),
        };
        let chunks = build_snapshot_chunks(2, 99, 7, &snap, 1024);
        assert!(chunks.len() > 1);
        let mut filters_out = Vec::new();
        let mut shared_out = Vec::new();
        for (idx, chunk) in chunks.iter().enumerate() {
            let MeshMsg::SubRouteSnapshotChunk {
                ordinal,
                total_chunks,
                seq,
                crc32,
                filters,
                shared,
                ..
            } = chunk
            else {
                panic!("expected SubRouteSnapshotChunk");
            };
            assert_eq!(*ordinal, idx as u32);
            assert_eq!(*total_chunks, chunks.len() as u32);
            assert_eq!(*seq, 42);
            assert_eq!(*crc32, 0x1234_5678);
            filters_out.extend(filters.iter().cloned());
            shared_out.extend(
                shared
                    .iter()
                    .map(|s| (s.share_group.clone(), s.filter.clone(), s.local_members)),
            );
        }
        assert_eq!(filters_out, snap.filters);
        assert_eq!(shared_out, snap.shared);
    }
}

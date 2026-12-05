use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use log::{error, info, warn};
use parking_lot::Mutex;
use snafu::ResultExt;
use sqlx::Row;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::catalog::TopicCatalog;
use crate::cluster::BrokerRegistry;
use crate::config::BrokerConfig;
use crate::errors::{BrokerError, DatabaseSnafu, NotCoordinatorSnafu};
use crate::metadata::BrokerMetadataStore;

// Standard Kafka coordinator protocol error codes.
pub const ERR_UNKNOWN_SERVER_ERROR: i16 = -1;
pub const ERR_NONE: i16 = 0;
pub const ERR_UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const ERR_NOT_COORDINATOR: i16 = 16;
pub const ERR_ILLEGAL_GENERATION: i16 = 22;
pub const ERR_INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
pub const ERR_INVALID_GROUP_ID: i16 = 24;
pub const ERR_UNKNOWN_MEMBER_ID: i16 = 25;
pub const ERR_INVALID_SESSION_TIMEOUT: i16 = 26;
pub const ERR_REBALANCE_IN_PROGRESS: i16 = 27;
pub const ERR_MEMBER_ID_REQUIRED: i16 = 79;
pub const ERR_FENCED_INSTANCE_ID: i16 = 82;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum GroupState {
    Empty = 0,
    PreparingRebalance = 1,
    CompletingRebalance = 2,
    Stable = 3,
    Dead = 4,
}

impl GroupState {
    pub fn as_kafka_str(self) -> &'static str {
        match self {
            GroupState::Empty => "Empty",
            GroupState::PreparingRebalance => "PreparingRebalance",
            GroupState::CompletingRebalance => "CompletingRebalance",
            GroupState::Stable => "Stable",
            GroupState::Dead => "Dead",
        }
    }

    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => GroupState::Empty,
            1 => GroupState::PreparingRebalance,
            2 => GroupState::CompletingRebalance,
            3 => GroupState::Stable,
            4 => GroupState::Dead,
            _ => GroupState::Empty,
        }
    }
}

/// Protocol candidate offered by a member in `JoinGroup`.
#[derive(Debug, Clone)]
pub struct JoinProtocol {
    pub name: String,
    pub metadata: Bytes,
}

/// Request payload passed from `protocol-kafka` into `GroupCoordinator::join_group`.
#[derive(Debug, Clone)]
pub struct JoinGroupInput {
    pub group_id: String,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub protocol_type: String,
    pub protocols: Vec<JoinProtocol>,
    /// True for `JoinGroup` v4+ (KIP-394): require member_id assignment before joining.
    pub require_known_member_id: bool,
}

/// Member metadata delivered to the group leader in `JoinGroupResponse`.
#[derive(Debug, Clone)]
pub struct JoinGroupMemberView {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub metadata: Bytes,
}

/// Outcome returned from `GroupCoordinator::join_group`.
#[derive(Debug, Clone)]
pub struct JoinGroupOutput {
    pub error_code: i16,
    pub generation_id: i32,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub leader_id: String,
    pub member_id: String,
    pub members: Vec<JoinGroupMemberView>,
}

/// Outcome returned from `GroupCoordinator::sync_group`.
#[derive(Debug, Clone)]
pub struct SyncGroupOutput {
    pub error_code: i16,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub assignment: Bytes,
}

/// Per-member leave request (supports both classic single leave and v3+ batch leave).
#[derive(Debug, Clone)]
pub struct LeaveMemberInput {
    pub member_id: String,
    pub group_instance_id: Option<String>,
}

/// Per-member leave result.
#[derive(Debug, Clone)]
pub struct LeaveMemberOutput {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub error_code: i16,
}

/// Offset commit entry.
#[derive(Debug, Clone)]
pub struct OffsetCommitEntry {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
}

/// Fetched committed offset entry.
#[derive(Debug, Clone)]
pub struct FetchedOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: Option<String>,
}

/// Summary for `ListGroups`.
#[derive(Debug, Clone)]
pub struct ListedGroup {
    pub group_id: String,
    pub protocol_type: String,
    pub group_state: String,
}

/// Full view for `DescribeGroups`.
#[derive(Debug, Clone)]
pub struct DescribedGroup {
    pub error_code: i16,
    pub group_id: String,
    pub state: String,
    pub protocol_type: String,
    pub protocol_name: String,
    pub members: Vec<DescribedGroupMember>,
}

#[derive(Debug, Clone)]
pub struct DescribedGroupMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub metadata: Bytes,
    pub assignment: Bytes,
}

struct MemberState {
    member_id: String,
    group_instance_id: Option<String>,
    client_id: String,
    client_host: String,
    session_timeout_ms: i32,
    rebalance_timeout_ms: i32,
    protocols: Vec<JoinProtocol>,
    assignment: Bytes,
    last_heartbeat: Instant,
    awaiting_join: Option<oneshot::Sender<JoinGroupOutput>>,
    awaiting_sync: Option<oneshot::Sender<SyncGroupOutput>>,
}

impl MemberState {
    fn metadata_for_protocol(&self, protocol_name: &str) -> Bytes {
        self.protocols
            .iter()
            .find(|p| p.name == protocol_name)
            .map(|p| p.metadata.clone())
            .unwrap_or_default()
    }

    fn supports_protocol(&self, name: &str) -> bool {
        self.protocols.iter().any(|p| p.name == name)
    }

    /// Notify any blocked JoinGroup / SyncGroup waiters that this static member instance was
    /// fenced by a newer incarnation (`KBC-004`).
    fn fail_waiters(&mut self, error_code: i16) {
        if let Some(tx) = self.awaiting_join.take() {
            let _ = tx.send(JoinGroupOutput {
                error_code,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: self.member_id.clone(),
                members: Vec::new(),
            });
        }
        if let Some(tx) = self.awaiting_sync.take() {
            let _ = tx.send(SyncGroupOutput {
                error_code,
                protocol_type: None,
                protocol_name: None,
                assignment: Bytes::new(),
            });
        }
    }
}

struct GroupEntry {
    group_id: String,
    state: GroupState,
    generation_id: i32,
    /// Monotonic local snapshot sequence per loaded `GroupEntry` to prevent out-of-order
    /// concurrent MySQL snapshot overwrites (`KBC-003`).
    state_version: u64,
    protocol_type: String,
    protocol_name: String,
    leader_id: String,
    members: HashMap<String, MemberState>,
    /// Members assigned a `member_id` via KIP-394 (`MEMBER_ID_REQUIRED`) awaiting their follow-up JoinGroup.
    pending_members: HashMap<String, Instant>,
    /// Static `group_instance_id -> member_id` index.
    static_members: HashMap<String, String>,
    rebalance_deadline: Option<Instant>,
    initial_delay_deadline: Option<Instant>,
    sync_deadline: Option<Instant>,
}

/// Join completion payload held until `persist_group_snapshot` commits durably to MySQL (`KB-003`).
struct PendingJoinCompletion {
    snapshot: PersistedGroupSnapshot,
    deliveries: Vec<(oneshot::Sender<JoinGroupOutput>, JoinGroupOutput)>,
}

impl GroupEntry {
    fn new(group_id: String, generation_id: i32, protocol_type: String) -> Self {
        Self {
            group_id,
            state: GroupState::Empty,
            generation_id,
            state_version: 0,
            protocol_type,
            protocol_name: String::new(),
            leader_id: String::new(),
            members: HashMap::new(),
            pending_members: HashMap::new(),
            static_members: HashMap::new(),
            rebalance_deadline: None,
            initial_delay_deadline: None,
            sync_deadline: None,
        }
    }

    fn candidate_protocols(&self) -> HashSet<String> {
        let mut iter = self.members.values();
        let Some(first) = iter.next() else {
            return HashSet::new();
        };
        let mut common: HashSet<String> = first.protocols.iter().map(|p| p.name.clone()).collect();
        for m in iter {
            common.retain(|name| m.supports_protocol(name));
        }
        common
    }

    fn select_protocol(&self) -> Option<String> {
        let candidates = self.candidate_protocols();
        if candidates.is_empty() {
            return None;
        }
        let mut votes: HashMap<String, usize> = HashMap::new();
        for m in self.members.values() {
            if let Some(first_supported) = m.protocols.iter().find(|p| candidates.contains(&p.name))
            {
                *votes.entry(first_supported.name.clone()).or_insert(0) += 1;
            }
        }
        candidates.into_iter().max_by(|a, b| {
            let va = votes.get(a).copied().unwrap_or(0);
            let vb = votes.get(b).copied().unwrap_or(0);
            va.cmp(&vb).then_with(|| b.cmp(a))
        })
    }

    fn all_members_joined(&self) -> bool {
        !self.members.is_empty() && self.members.values().all(|m| m.awaiting_join.is_some())
    }

    fn max_rebalance_timeout(&self) -> Duration {
        let ms = self
            .members
            .values()
            .map(|m| m.rebalance_timeout_ms)
            .max()
            .unwrap_or(30_000)
            .clamp(5_000, 300_000);
        Duration::from_millis(ms as u64)
    }

    fn cancel_awaiting_syncs(&mut self, error_code: i16) {
        for m in self.members.values_mut() {
            if let Some(tx) = m.awaiting_sync.take() {
                let _ = tx.send(SyncGroupOutput {
                    error_code,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }
        }
    }

    fn fail_all_waiters(&mut self, error_code: i16) {
        for m in self.members.values_mut() {
            if let Some(tx) = m.awaiting_join.take() {
                let _ = tx.send(JoinGroupOutput {
                    error_code,
                    generation_id: -1,
                    protocol_type: None,
                    protocol_name: None,
                    leader_id: String::new(),
                    member_id: m.member_id.clone(),
                    members: Vec::new(),
                });
            }
            if let Some(tx) = m.awaiting_sync.take() {
                let _ = tx.send(SyncGroupOutput {
                    error_code,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }
        }
    }

    fn enter_preparing_rebalance(&mut self, initial_delay: Option<Duration>) {
        self.cancel_awaiting_syncs(ERR_REBALANCE_IN_PROGRESS);
        self.state = GroupState::PreparingRebalance;
        let now = Instant::now();
        self.rebalance_deadline = Some(now + self.max_rebalance_timeout());
        self.initial_delay_deadline = initial_delay.map(|d| now + d);
        self.sync_deadline = None;
    }

    /// Prepare `PreparingRebalance -> CompletingRebalance` transition without waking waiters yet.
    ///
    /// Callers MUST durably persist `PendingJoinCompletion.snapshot` to MySQL BEFORE calling
    /// `deliver_join_completion` (`KB-003`).
    fn prepare_join_completion(&mut self) -> Option<PendingJoinCompletion> {
        self.rebalance_deadline = None;
        self.initial_delay_deadline = None;

        if self.members.is_empty() {
            self.state = GroupState::Empty;
            self.leader_id.clear();
            self.protocol_name.clear();
            return Some(PendingJoinCompletion {
                snapshot: self.snapshot_for_db(),
                deliveries: Vec::new(),
            });
        }

        let Some(selected_protocol) = self.select_protocol() else {
            let mut deliveries = Vec::new();
            for m in self.members.values_mut() {
                if let Some(tx) = m.awaiting_join.take() {
                    deliveries.push((
                        tx,
                        JoinGroupOutput {
                            error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: m.member_id.clone(),
                            members: Vec::new(),
                        },
                    ));
                }
            }
            self.members.clear();
            self.static_members.clear();
            self.state = GroupState::Empty;
            return Some(PendingJoinCompletion {
                snapshot: self.snapshot_for_db(),
                deliveries,
            });
        };

        self.generation_id += 1;
        self.protocol_name = selected_protocol.clone();

        if self.leader_id.is_empty() || !self.members.contains_key(&self.leader_id) {
            let mut ids: Vec<&String> = self.members.keys().collect();
            ids.sort();
            self.leader_id = ids[0].clone();
        }

        let leader_id = self.leader_id.clone();
        let generation_id = self.generation_id;
        let protocol_type = self.protocol_type.clone();

        let mut member_views: Vec<JoinGroupMemberView> = self
            .members
            .values()
            .map(|m| JoinGroupMemberView {
                member_id: m.member_id.clone(),
                group_instance_id: m.group_instance_id.clone(),
                metadata: m.metadata_for_protocol(&selected_protocol),
            })
            .collect();
        member_views.sort_by(|a, b| a.member_id.cmp(&b.member_id));

        let now = Instant::now();
        self.state = GroupState::CompletingRebalance;
        self.sync_deadline = Some(now + self.max_rebalance_timeout());

        let mut deliveries = Vec::with_capacity(self.members.len());
        for m in self.members.values_mut() {
            m.last_heartbeat = now;
            if let Some(tx) = m.awaiting_join.take() {
                let members_for_this = if m.member_id == leader_id {
                    member_views.clone()
                } else {
                    Vec::new()
                };
                deliveries.push((
                    tx,
                    JoinGroupOutput {
                        error_code: ERR_NONE,
                        generation_id,
                        protocol_type: Some(protocol_type.clone()),
                        protocol_name: Some(selected_protocol.clone()),
                        leader_id: leader_id.clone(),
                        member_id: m.member_id.clone(),
                        members: members_for_this,
                    },
                ));
            }
        }

        Some(PendingJoinCompletion {
            snapshot: self.snapshot_for_db(),
            deliveries,
        })
    }

    fn snapshot_for_db(&mut self) -> PersistedGroupSnapshot {
        self.state_version += 1;
        let members = self
            .members
            .values()
            .map(|m| PersistedMemberSnapshot {
                member_id: m.member_id.clone(),
                group_instance_id: m.group_instance_id.clone(),
                client_id: m.client_id.clone(),
                client_host: m.client_host.clone(),
                session_timeout_ms: m.session_timeout_ms,
                rebalance_timeout_ms: m.rebalance_timeout_ms,
                subscription_meta: m.metadata_for_protocol(&self.protocol_name),
                assignment: m.assignment.clone(),
            })
            .collect();
        PersistedGroupSnapshot {
            group_id: self.group_id.clone(),
            state_version: self.state_version,
            state: self.state,
            generation_id: self.generation_id,
            protocol_type: self.protocol_type.clone(),
            protocol_name: self.protocol_name.clone(),
            leader_id: self.leader_id.clone(),
            members,
        }
    }
}

struct PersistedGroupSnapshot {
    group_id: String,
    state_version: u64,
    state: GroupState,
    generation_id: i32,
    protocol_type: String,
    protocol_name: String,
    leader_id: String,
    members: Vec<PersistedMemberSnapshot>,
}

struct PersistedMemberSnapshot {
    member_id: String,
    group_instance_id: Option<String>,
    client_id: String,
    client_host: String,
    session_timeout_ms: i32,
    rebalance_timeout_ms: i32,
    subscription_meta: Bytes,
    assignment: Bytes,
}

struct SweepWork {
    join_completions: Vec<PendingJoinCompletion>,
    snapshots: Vec<PersistedGroupSnapshot>,
}

type PersistLockMap = Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<u64>>>>>;

/// Stateless Classic Consumer Group Coordinator backed by MySQL durability,
/// incarnation-fenced soft-affinity ownership (`KB-003`), per-group serialized
/// snapshot persistence (`KBC-003`), and full member restoration.
pub struct GroupCoordinator {
    store: BrokerMetadataStore,
    registry: Arc<BrokerRegistry>,
    catalog: Arc<TopicCatalog>,
    config: BrokerConfig,
    groups: Arc<Mutex<HashMap<String, GroupEntry>>>,
    persist_locks: PersistLockMap,
    load_lock: tokio::sync::Mutex<()>,
    shutdown_tx: watch::Sender<bool>,
    sweeper_task: Mutex<Option<JoinHandle<()>>>,
}

impl GroupCoordinator {
    pub fn start(
        store: BrokerMetadataStore,
        registry: Arc<BrokerRegistry>,
        catalog: Arc<TopicCatalog>,
        config: BrokerConfig,
    ) -> Arc<Self> {
        let groups: Arc<Mutex<HashMap<String, GroupEntry>>> = Arc::new(Mutex::new(HashMap::new()));
        let persist_locks: PersistLockMap = Arc::new(Mutex::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let coord = Arc::new(Self {
            store: store.clone(),
            registry: registry.clone(),
            catalog,
            config,
            groups: groups.clone(),
            persist_locks: persist_locks.clone(),
            load_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
            sweeper_task: Mutex::new(None),
        });

        let bg_groups = groups;
        let bg_persist = persist_locks;
        let bg_store = store;
        let bg_registry = registry;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let work = sweep_groups(&bg_groups, &bg_persist, &bg_registry);
                        for completion in work.join_completions {
                            deliver_join_completion(&bg_store, &bg_groups, &bg_persist, &bg_registry, completion).await;
                        }
                        for snap in work.snapshots {
                            if let Err(e) = persist_group_snapshot_serialized(&bg_persist, &bg_store, &snap).await {
                                error!(
                                    "broker={} persist swept group '{}' failed (evicting stale in-memory state): {e}",
                                    bg_registry.local().broker_id,
                                    snap.group_id
                                );
                                if let Some(mut evicted) = bg_groups.lock().remove(&snap.group_id) {
                                    evicted.fail_all_waiters(ERR_UNKNOWN_SERVER_ERROR);
                                }
                                bg_persist.lock().remove(&snap.group_id);
                            }
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });
        *coord.sweeper_task.lock() = Some(handle);
        coord
    }

    pub async fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
        let handle = self.sweeper_task.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let mut guard = self.groups.lock();
        for group in guard.values_mut() {
            group.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        guard.clear();
    }

    fn evict_group_as_not_coordinator(&self, group_id: &str) {
        if let Some(mut g) = self.groups.lock().remove(group_id) {
            info!(
                "broker={} stepping down as coordinator for group '{}'",
                self.registry.local().broker_id,
                group_id
            );
            g.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        self.persist_locks.lock().remove(group_id);
    }

    fn ensure_coordinator(&self, group_id: &str) -> Result<(), BrokerError> {
        if !self.registry.is_local_group_coordinator(group_id) {
            self.evict_group_as_not_coordinator(group_id);
            return NotCoordinatorSnafu {
                group_id: group_id.to_string(),
            }
            .fail();
        }
        Ok(())
    }

    /// Ensure `group_id` is hydrated from MySQL (`broker_consumer_group` + `broker_group_member`)
    /// so active members, assignments, static instances, and `generation_id` survive failover (`KB-003`).
    async fn ensure_group_loaded(&self, group_id: &str) -> Result<(), BrokerError> {
        if self.groups.lock().contains_key(group_id) {
            return Ok(());
        }
        let _load_guard = self.load_lock.lock().await;
        if self.groups.lock().contains_key(group_id) {
            return Ok(());
        }

        let row = sqlx::query(
            "SELECT state, generation_id, protocol_type, protocol_name, leader_id
             FROM broker_consumer_group WHERE group_id = ?",
        )
        .bind(group_id)
        .fetch_optional(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "load broker_consumer_group",
        })?;

        let entry = match row {
            Some(r) => {
                let state = GroupState::from_u8(r.get::<u8, _>("state"));
                let gen_id: i32 = r.get("generation_id");
                let protocol_type: String = r.get("protocol_type");
                let protocol_name: String = r.get("protocol_name");
                let leader_id: String = r.get("leader_id");

                let member_rows = load_persisted_members(&self.store, group_id).await?;
                let mut g = GroupEntry::new(group_id.to_string(), gen_id, protocol_type);
                g.protocol_name = protocol_name.clone();
                g.leader_id = leader_id;

                let now = Instant::now();
                for m in member_rows {
                    if let Some(ref inst) = m.group_instance_id {
                        g.static_members.insert(inst.clone(), m.member_id.clone());
                    }
                    let protocols = if protocol_name.is_empty() {
                        Vec::new()
                    } else {
                        vec![JoinProtocol {
                            name: protocol_name.clone(),
                            metadata: m.subscription_meta,
                        }]
                    };
                    g.members.insert(
                        m.member_id.clone(),
                        MemberState {
                            member_id: m.member_id,
                            group_instance_id: m.group_instance_id,
                            client_id: m.client_id,
                            client_host: m.client_host,
                            session_timeout_ms: m.session_timeout_ms,
                            rebalance_timeout_ms: m.rebalance_timeout_ms,
                            protocols,
                            assignment: m.assignment,
                            last_heartbeat: now,
                            awaiting_join: None,
                            awaiting_sync: None,
                        },
                    );
                }

                if g.members.is_empty() {
                    g.state = GroupState::Empty;
                } else if state == GroupState::Stable {
                    g.state = GroupState::Stable;
                } else {
                    // Previous coordinator crashed mid-rebalance: prompt surviving members to rejoin.
                    g.enter_preparing_rebalance(None);
                }

                info!(
                    "broker={} hydrated group '{}' (state={:?}, gen={}, members={})",
                    self.registry.local().broker_id,
                    group_id,
                    g.state,
                    g.generation_id,
                    g.members.len()
                );
                g
            }
            None => GroupEntry::new(group_id.to_string(), 0, String::new()),
        };

        self.groups
            .lock()
            .entry(group_id.to_string())
            .or_insert(entry);
        Ok(())
    }

    /// Handle Kafka `JoinGroup` (v0..v9), including KIP-394 (`MEMBER_ID_REQUIRED`) and
    /// KIP-345 static member fast-rejoin without rebalance (`KB-007`).
    pub async fn join_group(&self, input: JoinGroupInput) -> Result<JoinGroupOutput, BrokerError> {
        if input.group_id.is_empty() {
            return Ok(JoinGroupOutput {
                error_code: ERR_INVALID_GROUP_ID,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: String::new(),
                members: Vec::new(),
            });
        }
        self.ensure_coordinator(&input.group_id)?;

        if input.session_timeout_ms < self.config.group_min_session_timeout_ms
            || input.session_timeout_ms > self.config.group_max_session_timeout_ms
        {
            return Ok(JoinGroupOutput {
                error_code: ERR_INVALID_SESSION_TIMEOUT,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: input.member_id,
                members: Vec::new(),
            });
        }
        if input.protocols.is_empty() || input.protocol_type.is_empty() {
            return Ok(JoinGroupOutput {
                error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: input.member_id,
                members: Vec::new(),
            });
        }

        self.ensure_group_loaded(&input.group_id).await?;

        enum JoinAction {
            StaticFastRejoin(Box<(JoinGroupOutput, PersistedGroupSnapshot)>),
            Await {
                rx: oneshot::Receiver<JoinGroupOutput>,
                completion: Option<PendingJoinCompletion>,
            },
        }

        let action = {
            let mut guard = self.groups.lock();
            let group = guard
                .entry(input.group_id.clone())
                .or_insert_with(|| GroupEntry::new(input.group_id.clone(), 0, String::new()));

            let now = Instant::now();
            group.pending_members.retain(|_, exp| *exp > now);

            // Validate protocol_type and protocol intersection against existing members.
            if !group.members.is_empty() {
                if !group.protocol_type.is_empty() && group.protocol_type != input.protocol_type {
                    return Ok(JoinGroupOutput {
                        error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                        generation_id: -1,
                        protocol_type: None,
                        protocol_name: None,
                        leader_id: String::new(),
                        member_id: input.member_id,
                        members: Vec::new(),
                    });
                }
                let common = group.candidate_protocols();
                if !common.is_empty() && !input.protocols.iter().any(|p| common.contains(&p.name)) {
                    return Ok(JoinGroupOutput {
                        error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                        generation_id: -1,
                        protocol_type: None,
                        protocol_name: None,
                        leader_id: String::new(),
                        member_id: input.member_id,
                        members: Vec::new(),
                    });
                }
            }

            // KIP-345 static membership rejoin in Stable state: if group_instance_id matches
            // an existing live member whose protocol & subscription metadata are unchanged,
            // fence the old member_id and return the current generation WITHOUT rebalancing (`KB-007`).
            if let Some(ref inst_id) = input.group_instance_id
                && group.state == GroupState::Stable
                && let Some(old_id) = group.static_members.get(inst_id).cloned()
                && let Some(old_member) = group.members.get(&old_id)
                && !group.protocol_name.is_empty()
                && input
                    .protocols
                    .iter()
                    .find(|p| p.name == group.protocol_name)
                    .map(|p| p.metadata == old_member.metadata_for_protocol(&group.protocol_name))
                    .unwrap_or(false)
            {
                let mut old_member = group.members.remove(&old_id).unwrap();
                old_member.fail_waiters(ERR_FENCED_INSTANCE_ID);
                let new_member_id = if input.member_id.is_empty() || input.member_id == old_id {
                    format!("{}-{inst_id}-{}", input.client_id, Uuid::new_v4())
                } else {
                    input.member_id.clone()
                };
                if group.leader_id == old_id {
                    group.leader_id = new_member_id.clone();
                }
                group
                    .static_members
                    .insert(inst_id.clone(), new_member_id.clone());

                let replaced = MemberState {
                    member_id: new_member_id.clone(),
                    group_instance_id: Some(inst_id.clone()),
                    client_id: input.client_id,
                    client_host: input.client_host,
                    session_timeout_ms: input.session_timeout_ms,
                    rebalance_timeout_ms: if input.rebalance_timeout_ms > 0 {
                        input.rebalance_timeout_ms
                    } else {
                        input.session_timeout_ms
                    },
                    protocols: input.protocols,
                    assignment: old_member.assignment,
                    last_heartbeat: now,
                    awaiting_join: None,
                    awaiting_sync: None,
                };
                group.members.insert(new_member_id.clone(), replaced);

                let proto_name = group.protocol_name.clone();
                let members_for_this = if group.leader_id == new_member_id {
                    let mut views: Vec<JoinGroupMemberView> = group
                        .members
                        .values()
                        .map(|m| JoinGroupMemberView {
                            member_id: m.member_id.clone(),
                            group_instance_id: m.group_instance_id.clone(),
                            metadata: m.metadata_for_protocol(&proto_name),
                        })
                        .collect();
                    views.sort_by(|a, b| a.member_id.cmp(&b.member_id));
                    views
                } else {
                    Vec::new()
                };

                let out = JoinGroupOutput {
                    error_code: ERR_NONE,
                    generation_id: group.generation_id,
                    protocol_type: Some(group.protocol_type.clone()),
                    protocol_name: Some(proto_name),
                    leader_id: group.leader_id.clone(),
                    member_id: new_member_id,
                    members: members_for_this,
                };
                let snap = group.snapshot_for_db();
                JoinAction::StaticFastRejoin(Box::new((out, snap)))
            } else {
                // Standard JoinGroup path (dynamic or static with subscription change / new member).
                let assigned_member_id = if let Some(ref inst_id) = input.group_instance_id {
                    if let Some(old_id) = group.static_members.get(inst_id).cloned()
                        && (input.member_id.is_empty() || input.member_id != old_id)
                    {
                        if let Some(mut old_member) = group.members.remove(&old_id) {
                            old_member.fail_waiters(ERR_FENCED_INSTANCE_ID);
                        }
                        if group.leader_id == old_id {
                            group.leader_id.clear();
                        }
                    }
                    if input.member_id.is_empty() {
                        format!("{}-{inst_id}-{}", input.client_id, Uuid::new_v4())
                    } else {
                        input.member_id.clone()
                    }
                } else if input.member_id.is_empty() {
                    let new_id = format!("{}-{}", input.client_id, Uuid::new_v4());
                    if input.require_known_member_id {
                        let ttl = Duration::from_millis(input.session_timeout_ms.max(6_000) as u64);
                        group.pending_members.insert(new_id.clone(), now + ttl);
                        return Ok(JoinGroupOutput {
                            error_code: ERR_MEMBER_ID_REQUIRED,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: new_id,
                            members: Vec::new(),
                        });
                    }
                    new_id
                } else {
                    if !group.members.contains_key(&input.member_id)
                        && group.pending_members.remove(&input.member_id).is_none()
                    {
                        return Ok(JoinGroupOutput {
                            error_code: ERR_UNKNOWN_MEMBER_ID,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: String::new(),
                            members: Vec::new(),
                        });
                    }
                    input.member_id.clone()
                };

                let was_empty = group.members.is_empty();
                if group.protocol_type.is_empty() || was_empty {
                    group.protocol_type = input.protocol_type.clone();
                }

                let (tx, rx) = oneshot::channel();
                let rebalance_timeout_ms = if input.rebalance_timeout_ms > 0 {
                    input.rebalance_timeout_ms
                } else {
                    input.session_timeout_ms
                };

                if let Some(ref inst_id) = input.group_instance_id {
                    group
                        .static_members
                        .insert(inst_id.clone(), assigned_member_id.clone());
                }

                let member = group
                    .members
                    .entry(assigned_member_id.clone())
                    .or_insert_with(|| MemberState {
                        member_id: assigned_member_id.clone(),
                        group_instance_id: input.group_instance_id.clone(),
                        client_id: input.client_id.clone(),
                        client_host: input.client_host.clone(),
                        session_timeout_ms: input.session_timeout_ms,
                        rebalance_timeout_ms,
                        protocols: input.protocols.clone(),
                        assignment: Bytes::new(),
                        last_heartbeat: now,
                        awaiting_join: None,
                        awaiting_sync: None,
                    });
                member.session_timeout_ms = input.session_timeout_ms;
                member.rebalance_timeout_ms = rebalance_timeout_ms;
                member.protocols = input.protocols;
                member.client_id = input.client_id;
                member.client_host = input.client_host;
                member.last_heartbeat = now;
                member.awaiting_join = Some(tx);

                if group.state != GroupState::PreparingRebalance {
                    let delay = if was_empty && self.config.group_initial_rebalance_delay_ms > 0 {
                        Some(Duration::from_millis(
                            self.config.group_initial_rebalance_delay_ms,
                        ))
                    } else {
                        None
                    };
                    group.enter_preparing_rebalance(delay);
                }

                let delay_ready = group
                    .initial_delay_deadline
                    .map(|d| Instant::now() >= d)
                    .unwrap_or(true);

                let completion = if group.all_members_joined() && delay_ready {
                    group.prepare_join_completion()
                } else {
                    None
                };

                JoinAction::Await { rx, completion }
            }
        };

        match action {
            JoinAction::StaticFastRejoin(boxed) => {
                let (out, snap) = *boxed;
                if let Err(e) =
                    persist_group_snapshot_serialized(&self.persist_locks, &self.store, &snap).await
                {
                    error!(
                        "broker={} persist static fast-rejoin for group '{}' failed: {e}",
                        self.registry.local().broker_id,
                        snap.group_id
                    );
                    self.groups.lock().remove(&snap.group_id);
                    self.persist_locks.lock().remove(&snap.group_id);
                    return Err(e);
                }
                info!(
                    "broker={} static fast-rejoin group='{}' member='{}' kept gen={}",
                    self.registry.local().broker_id,
                    snap.group_id,
                    out.member_id,
                    out.generation_id
                );
                Ok(out)
            }
            JoinAction::Await { rx, completion } => {
                if let Some(c) = completion {
                    deliver_join_completion(
                        &self.store,
                        &self.groups,
                        &self.persist_locks,
                        &self.registry,
                        c,
                    )
                    .await;
                }
                match rx.await {
                    Ok(out) => Ok(out),
                    Err(_) => {
                        let code = if !self.registry.is_local_group_coordinator(&input.group_id) {
                            ERR_NOT_COORDINATOR
                        } else {
                            ERR_REBALANCE_IN_PROGRESS
                        };
                        Ok(JoinGroupOutput {
                            error_code: code,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: String::new(),
                            members: Vec::new(),
                        })
                    }
                }
            }
        }
    }

    /// Handle Kafka `SyncGroup` (v0..v5), persisting assignments durably BEFORE waking followers (`KB-003`).
    pub async fn sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        assignments: HashMap<String, Bytes>,
    ) -> Result<SyncGroupOutput, BrokerError> {
        if group_id.is_empty() {
            return Ok(SyncGroupOutput {
                error_code: ERR_INVALID_GROUP_ID,
                protocol_type: None,
                protocol_name: None,
                assignment: Bytes::new(),
            });
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        struct LeaderSyncCommit {
            leader_out: SyncGroupOutput,
            snapshot: PersistedGroupSnapshot,
            follower_deliveries: Vec<(oneshot::Sender<SyncGroupOutput>, SyncGroupOutput)>,
        }

        enum Action {
            Immediate(Box<SyncGroupOutput>),
            LeaderCommit(Box<LeaderSyncCommit>),
            Wait(oneshot::Receiver<SyncGroupOutput>),
        }

        let action = {
            let mut guard = self.groups.lock();
            let Some(group) = guard.get_mut(group_id) else {
                return Ok(SyncGroupOutput {
                    error_code: ERR_UNKNOWN_MEMBER_ID,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            };

            if let Some(inst) = group_instance_id
                && let Some(active_id) = group.static_members.get(inst)
                && active_id != member_id
            {
                return Ok(SyncGroupOutput {
                    error_code: ERR_FENCED_INSTANCE_ID,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }

            if !group.members.contains_key(member_id) {
                return Ok(SyncGroupOutput {
                    error_code: ERR_UNKNOWN_MEMBER_ID,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }
            if generation_id != group.generation_id {
                return Ok(SyncGroupOutput {
                    error_code: ERR_ILLEGAL_GENERATION,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }

            match group.state {
                GroupState::PreparingRebalance => Action::Immediate(Box::new(SyncGroupOutput {
                    error_code: ERR_REBALANCE_IN_PROGRESS,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                })),
                GroupState::Stable => {
                    let member = group.members.get_mut(member_id).unwrap();
                    member.last_heartbeat = Instant::now();
                    Action::Immediate(Box::new(SyncGroupOutput {
                        error_code: ERR_NONE,
                        protocol_type: Some(group.protocol_type.clone()),
                        protocol_name: Some(group.protocol_name.clone()),
                        assignment: member.assignment.clone(),
                    }))
                }
                GroupState::CompletingRebalance => {
                    let now = Instant::now();
                    if member_id == group.leader_id {
                        let proto_type = group.protocol_type.clone();
                        let proto_name = group.protocol_name.clone();
                        let mut follower_deliveries = Vec::new();
                        for (mid, m) in group.members.iter_mut() {
                            m.assignment = assignments.get(mid).cloned().unwrap_or_default();
                            m.last_heartbeat = now;
                            if mid != member_id
                                && let Some(tx) = m.awaiting_sync.take()
                            {
                                follower_deliveries.push((
                                    tx,
                                    SyncGroupOutput {
                                        error_code: ERR_NONE,
                                        protocol_type: Some(proto_type.clone()),
                                        protocol_name: Some(proto_name.clone()),
                                        assignment: m.assignment.clone(),
                                    },
                                ));
                            }
                        }
                        let leader_assignment = group
                            .members
                            .get(member_id)
                            .map(|m| m.assignment.clone())
                            .unwrap_or_default();
                        group.state = GroupState::Stable;
                        group.sync_deadline = None;
                        let snapshot = group.snapshot_for_db();
                        Action::LeaderCommit(Box::new(LeaderSyncCommit {
                            leader_out: SyncGroupOutput {
                                error_code: ERR_NONE,
                                protocol_type: Some(proto_type),
                                protocol_name: Some(proto_name),
                                assignment: leader_assignment,
                            },
                            snapshot,
                            follower_deliveries,
                        }))
                    } else {
                        let (tx, rx) = oneshot::channel();
                        let member = group.members.get_mut(member_id).unwrap();
                        member.last_heartbeat = now;
                        member.awaiting_sync = Some(tx);
                        Action::Wait(rx)
                    }
                }
                GroupState::Empty | GroupState::Dead => {
                    Action::Immediate(Box::new(SyncGroupOutput {
                        error_code: ERR_UNKNOWN_MEMBER_ID,
                        protocol_type: None,
                        protocol_name: None,
                        assignment: Bytes::new(),
                    }))
                }
            }
        };

        match action {
            Action::Immediate(out) => Ok(*out),
            Action::LeaderCommit(commit) => {
                let commit = *commit;
                match persist_group_snapshot_serialized(
                    &self.persist_locks,
                    &self.store,
                    &commit.snapshot,
                )
                .await
                {
                    Ok(()) => {
                        info!(
                            "broker={} group='{}' stabilized at gen={} (members={})",
                            self.registry.local().broker_id,
                            commit.snapshot.group_id,
                            commit.snapshot.generation_id,
                            commit.snapshot.members.len()
                        );
                        for (tx, out) in commit.follower_deliveries {
                            let _ = tx.send(out);
                        }
                        Ok(commit.leader_out)
                    }
                    Err(e) => {
                        error!(
                            "broker={} persist group '{}' after SyncGroup failed (evicting group): {e}",
                            self.registry.local().broker_id,
                            commit.snapshot.group_id
                        );
                        self.groups.lock().remove(&commit.snapshot.group_id);
                        self.persist_locks.lock().remove(&commit.snapshot.group_id);
                        for (tx, _) in commit.follower_deliveries {
                            let _ = tx.send(SyncGroupOutput {
                                error_code: ERR_UNKNOWN_SERVER_ERROR,
                                protocol_type: None,
                                protocol_name: None,
                                assignment: Bytes::new(),
                            });
                        }
                        Err(e)
                    }
                }
            }
            Action::Wait(rx) => match rx.await {
                Ok(out) => Ok(out),
                Err(_) => {
                    let code = if !self.registry.is_local_group_coordinator(group_id) {
                        ERR_NOT_COORDINATOR
                    } else {
                        ERR_REBALANCE_IN_PROGRESS
                    };
                    Ok(SyncGroupOutput {
                        error_code: code,
                        protocol_type: None,
                        protocol_name: None,
                        assignment: Bytes::new(),
                    })
                }
            },
        }
    }

    /// Handle Kafka `Heartbeat` (v0..v4).
    pub async fn heartbeat(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Result<i16, BrokerError> {
        if group_id.is_empty() {
            return Ok(ERR_INVALID_GROUP_ID);
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        let mut guard = self.groups.lock();
        let Some(group) = guard.get_mut(group_id) else {
            return Ok(ERR_UNKNOWN_MEMBER_ID);
        };

        if let Some(inst) = group_instance_id
            && let Some(active_id) = group.static_members.get(inst)
            && active_id != member_id
        {
            return Ok(ERR_FENCED_INSTANCE_ID);
        }

        let Some(member) = group.members.get_mut(member_id) else {
            return Ok(ERR_UNKNOWN_MEMBER_ID);
        };

        if generation_id != group.generation_id {
            return Ok(ERR_ILLEGAL_GENERATION);
        }

        member.last_heartbeat = Instant::now();
        match group.state {
            GroupState::PreparingRebalance => Ok(ERR_REBALANCE_IN_PROGRESS),
            GroupState::Stable | GroupState::CompletingRebalance => Ok(ERR_NONE),
            GroupState::Empty | GroupState::Dead => Ok(ERR_UNKNOWN_MEMBER_ID),
        }
    }

    /// Handle Kafka `LeaveGroup` (v0..v5).
    pub async fn leave_group(
        &self,
        group_id: &str,
        members_to_leave: Vec<LeaveMemberInput>,
    ) -> Result<(i16, Vec<LeaveMemberOutput>), BrokerError> {
        if group_id.is_empty() {
            return Ok((ERR_INVALID_GROUP_ID, Vec::new()));
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        let (results, completion_to_deliver, snap_to_persist) = {
            let mut guard = self.groups.lock();
            let Some(group) = guard.get_mut(group_id) else {
                let res = members_to_leave
                    .into_iter()
                    .map(|m| LeaveMemberOutput {
                        member_id: m.member_id,
                        group_instance_id: m.group_instance_id,
                        error_code: ERR_UNKNOWN_MEMBER_ID,
                    })
                    .collect();
                return Ok((ERR_NONE, res));
            };

            let mut removed_any = false;
            let mut outputs = Vec::with_capacity(members_to_leave.len());

            for item in members_to_leave {
                let resolved_id = if !item.member_id.is_empty() {
                    Some(item.member_id.clone())
                } else if let Some(ref inst) = item.group_instance_id {
                    group.static_members.get(inst).cloned()
                } else {
                    None
                };

                let code = match resolved_id {
                    Some(mid) if group.members.contains_key(&mid) => {
                        if let Some(removed) = group.members.remove(&mid)
                            && let Some(inst) = removed.group_instance_id
                        {
                            group.static_members.remove(&inst);
                        }
                        if group.leader_id == mid {
                            group.leader_id.clear();
                        }
                        removed_any = true;
                        ERR_NONE
                    }
                    _ => ERR_UNKNOWN_MEMBER_ID,
                };
                outputs.push(LeaveMemberOutput {
                    member_id: item.member_id,
                    group_instance_id: item.group_instance_id,
                    error_code: code,
                });
            }

            let mut completion = None;
            let mut snap = None;
            if removed_any {
                if group.members.is_empty() {
                    group.state = GroupState::Empty;
                    group.leader_id.clear();
                    group.protocol_name.clear();
                    group.rebalance_deadline = None;
                    group.sync_deadline = None;
                    snap = Some(group.snapshot_for_db());
                } else if group.state == GroupState::PreparingRebalance {
                    let delay_ready = group
                        .initial_delay_deadline
                        .map(|d| Instant::now() >= d)
                        .unwrap_or(true);
                    if group.all_members_joined() && delay_ready {
                        completion = group.prepare_join_completion();
                    } else {
                        snap = Some(group.snapshot_for_db());
                    }
                } else {
                    group.enter_preparing_rebalance(None);
                    snap = Some(group.snapshot_for_db());
                }
            }

            (outputs, completion, snap)
        };

        if let Some(c) = completion_to_deliver {
            deliver_join_completion(
                &self.store,
                &self.groups,
                &self.persist_locks,
                &self.registry,
                c,
            )
            .await;
        } else if let Some(snap) = snap_to_persist {
            if let Err(e) =
                persist_group_snapshot_serialized(&self.persist_locks, &self.store, &snap).await
            {
                error!(
                    "broker={} persist group '{group_id}' after LeaveGroup failed: {e}",
                    self.registry.local().broker_id
                );
                self.groups.lock().remove(group_id);
                self.persist_locks.lock().remove(group_id);
                return Err(e);
            }
            info!(
                "broker={} LeaveGroup processed for group='{}' (remaining_members={}, state={:?})",
                self.registry.local().broker_id,
                group_id,
                snap.members.len(),
                snap.state
            );
        }

        Ok((ERR_NONE, results))
    }

    /// Handle Kafka `OffsetCommit` (v2..v9), persisting offsets durably to MySQL.
    ///
    /// Enforces strict membership, generation, static instance fencing, and `Stable` state
    /// (`KB-007`, `KBC-004`).
    pub async fn offset_commit(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        entries: Vec<OffsetCommitEntry>,
    ) -> Result<Vec<(String, i32, i16)>, BrokerError> {
        if group_id.is_empty() {
            return Ok(entries
                .into_iter()
                .map(|e| (e.topic, e.partition, ERR_INVALID_GROUP_ID))
                .collect());
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        // Validate member, static instance, generation, and group state (`KBC-004`).
        {
            let guard = self.groups.lock();
            if let Some(group) = guard.get(group_id) {
                if generation_id >= 0 {
                    if let Some(inst) = group_instance_id
                        && let Some(active_id) = group.static_members.get(inst)
                        && active_id != member_id
                    {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_FENCED_INSTANCE_ID))
                            .collect());
                    }
                    if member_id.is_empty() || !group.members.contains_key(member_id) {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_UNKNOWN_MEMBER_ID))
                            .collect());
                    }
                    if generation_id != group.generation_id {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_ILLEGAL_GENERATION))
                            .collect());
                    }
                    if group.state != GroupState::Stable {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_REBALANCE_IN_PROGRESS))
                            .collect());
                    }
                } else if !group.members.is_empty() {
                    // Standalone/admin offset commits (generation_id < 0) are only valid on Empty groups.
                    return Ok(entries
                        .into_iter()
                        .map(|e| (e.topic, e.partition, ERR_ILLEGAL_GENERATION))
                        .collect());
                }
            }
        }

        // Ensure group row exists in `broker_consumer_group` for ListGroups/DescribeGroups visibility.
        sqlx::query(
            "INSERT IGNORE INTO broker_consumer_group (group_id, state, generation_id)
             VALUES (?, ?, 0)",
        )
        .bind(group_id)
        .bind(GroupState::Empty as u8)
        .execute(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "ensure broker_consumer_group row for offset commit",
        })?;

        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            let topic = match self.catalog.get_topic(&entry.topic).await? {
                Some(t) => t,
                None => {
                    results.push((entry.topic, entry.partition, ERR_UNKNOWN_TOPIC_OR_PARTITION));
                    continue;
                }
            };
            if topic.stream_id_for_partition(entry.partition).is_none() {
                results.push((entry.topic, entry.partition, ERR_UNKNOWN_TOPIC_OR_PARTITION));
                continue;
            }
            sqlx::query(
                "INSERT INTO broker_committed_offset
                 (group_id, topic_id, partition_idx, committed_offset, leader_epoch, metadata, committed_at)
                 VALUES (?, ?, ?, ?, ?, ?, NOW(3))
                 ON DUPLICATE KEY UPDATE
                   committed_offset = VALUES(committed_offset),
                   leader_epoch = VALUES(leader_epoch),
                   metadata = VALUES(metadata),
                   committed_at = NOW(3)",
            )
            .bind(group_id)
            .bind(topic.topic_id.as_bytes().as_slice())
            .bind(entry.partition)
            .bind(entry.offset)
            .bind(entry.leader_epoch)
            .bind(&entry.metadata)
            .execute(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "upsert broker_committed_offset",
            })?;
            results.push((entry.topic, entry.partition, ERR_NONE));
        }

        Ok(results)
    }

    /// Handle Kafka `OffsetFetch` (v1..v9).
    pub async fn offset_fetch(
        &self,
        group_id: &str,
        requested: Option<Vec<(String, Vec<i32>)>>,
    ) -> Result<Vec<FetchedOffset>, BrokerError> {
        self.ensure_coordinator(group_id)?;

        let rows = sqlx::query(
            "SELECT t.topic_name, o.partition_idx, o.committed_offset, o.leader_epoch, o.metadata
             FROM broker_committed_offset o
             JOIN broker_topic t ON t.topic_id = o.topic_id
             WHERE o.group_id = ?",
        )
        .bind(group_id)
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "query broker_committed_offset",
        })?;

        let mut committed: HashMap<(String, i32), (i64, i32, String)> = HashMap::new();
        for r in rows {
            let topic_name: String = r.get("topic_name");
            let partition: i32 = r.get("partition_idx");
            let offset: i64 = r.get("committed_offset");
            let leader_epoch: i32 = r.get("leader_epoch");
            let metadata: String = r.get("metadata");
            committed.insert((topic_name, partition), (offset, leader_epoch, metadata));
        }

        match requested {
            None => Ok(committed
                .into_iter()
                .map(
                    |((topic, partition), (offset, leader_epoch, metadata))| FetchedOffset {
                        topic,
                        partition,
                        offset,
                        leader_epoch,
                        metadata: if metadata.is_empty() {
                            None
                        } else {
                            Some(metadata)
                        },
                    },
                )
                .collect()),
            Some(topics) => {
                let mut out = Vec::new();
                for (topic, partitions) in topics {
                    for partition in partitions {
                        if let Some((offset, leader_epoch, metadata)) =
                            committed.get(&(topic.clone(), partition))
                        {
                            out.push(FetchedOffset {
                                topic: topic.clone(),
                                partition,
                                offset: *offset,
                                leader_epoch: *leader_epoch,
                                metadata: if metadata.is_empty() {
                                    None
                                } else {
                                    Some(metadata.clone())
                                },
                            });
                        } else {
                            out.push(FetchedOffset {
                                topic: topic.clone(),
                                partition,
                                offset: -1,
                                leader_epoch: -1,
                                metadata: None,
                            });
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    /// Handle Kafka `ListGroups` (v0..v5).
    pub async fn list_groups(
        &self,
        states_filter: &[String],
    ) -> Result<Vec<ListedGroup>, BrokerError> {
        let rows = sqlx::query(
            "SELECT group_id, state, protocol_type FROM broker_consumer_group ORDER BY group_id ASC",
        )
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "list broker_consumer_group",
        })?;

        let mut out = Vec::new();
        for r in rows {
            let group_id: String = r.get("group_id");
            let state = GroupState::from_u8(r.get::<u8, _>("state"));
            if state == GroupState::Dead {
                continue;
            }
            let state_str = state.as_kafka_str().to_string();
            if !states_filter.is_empty()
                && !states_filter
                    .iter()
                    .any(|f| f.eq_ignore_ascii_case(&state_str))
            {
                continue;
            }
            out.push(ListedGroup {
                group_id,
                protocol_type: r.get("protocol_type"),
                group_state: state_str,
            });
        }
        Ok(out)
    }

    /// Handle Kafka `DescribeGroups` (v0..v5), including persisted `broker_group_member` rows
    /// for unloaded groups (`KB-003`).
    pub async fn describe_groups(
        &self,
        group_ids: &[String],
    ) -> Result<Vec<DescribedGroup>, BrokerError> {
        let mut results = Vec::with_capacity(group_ids.len());
        for gid in group_ids {
            if !self.registry.is_local_group_coordinator(gid) {
                results.push(DescribedGroup {
                    error_code: ERR_NOT_COORDINATOR,
                    group_id: gid.clone(),
                    state: "Dead".to_string(),
                    protocol_type: String::new(),
                    protocol_name: String::new(),
                    members: Vec::new(),
                });
                continue;
            }

            let mem_view = {
                let guard = self.groups.lock();
                guard.get(gid).map(|g| DescribedGroup {
                    error_code: ERR_NONE,
                    group_id: g.group_id.clone(),
                    state: g.state.as_kafka_str().to_string(),
                    protocol_type: g.protocol_type.clone(),
                    protocol_name: g.protocol_name.clone(),
                    members: g
                        .members
                        .values()
                        .map(|m| DescribedGroupMember {
                            member_id: m.member_id.clone(),
                            group_instance_id: m.group_instance_id.clone(),
                            client_id: m.client_id.clone(),
                            client_host: m.client_host.clone(),
                            metadata: m.metadata_for_protocol(&g.protocol_name),
                            assignment: m.assignment.clone(),
                        })
                        .collect(),
                })
            };

            if let Some(view) = mem_view {
                results.push(view);
                continue;
            }

            let row = sqlx::query(
                "SELECT state, protocol_type, protocol_name FROM broker_consumer_group WHERE group_id = ?",
            )
            .bind(gid)
            .fetch_optional(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "describe broker_consumer_group",
            })?;

            match row {
                Some(r) => {
                    let st = GroupState::from_u8(r.get::<u8, _>("state"));
                    let persisted_members = load_persisted_members(&self.store, gid).await?;
                    let members = persisted_members
                        .into_iter()
                        .map(|m| DescribedGroupMember {
                            member_id: m.member_id,
                            group_instance_id: m.group_instance_id,
                            client_id: m.client_id,
                            client_host: m.client_host,
                            metadata: m.subscription_meta,
                            assignment: m.assignment,
                        })
                        .collect();
                    results.push(DescribedGroup {
                        error_code: ERR_NONE,
                        group_id: gid.clone(),
                        state: st.as_kafka_str().to_string(),
                        protocol_type: r.get("protocol_type"),
                        protocol_name: r.get("protocol_name"),
                        members,
                    });
                }
                None => {
                    results.push(DescribedGroup {
                        error_code: ERR_NONE,
                        group_id: gid.clone(),
                        state: "Dead".to_string(),
                        protocol_type: String::new(),
                        protocol_name: String::new(),
                        members: Vec::new(),
                    });
                }
            }
        }
        Ok(results)
    }
}

/// Durably persist a Join completion snapshot BEFORE delivering `JoinGroupOutput` to waiters (`KB-003`, `KBC-003`).
async fn deliver_join_completion(
    store: &BrokerMetadataStore,
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    registry: &BrokerRegistry,
    completion: PendingJoinCompletion,
) {
    match persist_group_snapshot_serialized(persist_locks, store, &completion.snapshot).await {
        Ok(()) => {
            info!(
                "broker={} group='{}' completed join phase (gen={}, leader='{}', members={})",
                registry.local().broker_id,
                completion.snapshot.group_id,
                completion.snapshot.generation_id,
                completion.snapshot.leader_id,
                completion.snapshot.members.len()
            );
            for (tx, out) in completion.deliveries {
                let _ = tx.send(out);
            }
        }
        Err(e) => {
            error!(
                "broker={} persist group '{}' after JoinGroup failed (evicting unpersisted state): {e}",
                registry.local().broker_id,
                completion.snapshot.group_id
            );
            groups.lock().remove(&completion.snapshot.group_id);
            persist_locks.lock().remove(&completion.snapshot.group_id);
            for (tx, out) in completion.deliveries {
                let _ = tx.send(JoinGroupOutput {
                    error_code: ERR_UNKNOWN_SERVER_ERROR,
                    generation_id: -1,
                    protocol_type: None,
                    protocol_name: None,
                    leader_id: String::new(),
                    member_id: out.member_id,
                    members: Vec::new(),
                });
            }
        }
    }
}

/// Periodic sweeper handling initial rebalance delay expiry, Join/Sync timeouts,
/// session timeouts, and coordinator ownership handoff.
fn sweep_groups(
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    registry: &BrokerRegistry,
) -> SweepWork {
    let now = Instant::now();
    let mut work = SweepWork {
        join_completions: Vec::new(),
        snapshots: Vec::new(),
    };
    let mut guard = groups.lock();

    // Evict groups we no longer own due to rendezvous topology shift or incarnation fencing.
    let unowned: Vec<String> = guard
        .keys()
        .filter(|gid| !registry.is_local_group_coordinator(gid))
        .cloned()
        .collect();
    for gid in unowned {
        if let Some(mut g) = guard.remove(&gid) {
            info!(
                "broker={} evicting unowned group '{}' from local coordinator",
                registry.local().broker_id,
                gid
            );
            g.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        persist_locks.lock().remove(&gid);
    }

    for group in guard.values_mut() {
        group.pending_members.retain(|_, exp| *exp > now);

        match group.state {
            GroupState::PreparingRebalance => {
                let delay_ready = group
                    .initial_delay_deadline
                    .map(|d| now >= d)
                    .unwrap_or(true);
                if group.all_members_joined() && delay_ready {
                    if let Some(c) = group.prepare_join_completion() {
                        work.join_completions.push(c);
                    }
                } else if let Some(deadline) = group.rebalance_deadline
                    && now >= deadline
                {
                    let stale: Vec<String> = group
                        .members
                        .iter()
                        .filter(|(_, m)| m.awaiting_join.is_none())
                        .map(|(id, _)| id.clone())
                        .collect();
                    if !stale.is_empty() {
                        warn!(
                            "broker={} group='{}' rebalance timeout expired; dropping {} unjoined member(s)",
                            registry.local().broker_id,
                            group.group_id,
                            stale.len()
                        );
                    }
                    for id in stale {
                        if let Some(m) = group.members.remove(&id)
                            && let Some(inst) = m.group_instance_id
                        {
                            group.static_members.remove(&inst);
                        }
                        if group.leader_id == id {
                            group.leader_id.clear();
                        }
                    }
                    if let Some(c) = group.prepare_join_completion() {
                        work.join_completions.push(c);
                    }
                }
            }
            GroupState::CompletingRebalance => {
                if let Some(deadline) = group.sync_deadline
                    && now >= deadline
                {
                    let leader = group.leader_id.clone();
                    warn!(
                        "broker={} group='{}' SyncGroup leader '{}' timed out; restarting rebalance",
                        registry.local().broker_id,
                        group.group_id,
                        leader
                    );
                    if let Some(m) = group.members.remove(&leader)
                        && let Some(inst) = m.group_instance_id
                    {
                        group.static_members.remove(&inst);
                    }
                    group.leader_id.clear();
                    if group.members.is_empty() {
                        group.state = GroupState::Empty;
                        group.sync_deadline = None;
                    } else {
                        group.enter_preparing_rebalance(None);
                    }
                    work.snapshots.push(group.snapshot_for_db());
                }
            }
            GroupState::Stable => {
                let expired: Vec<String> = group
                    .members
                    .iter()
                    .filter(|(_, m)| {
                        now.duration_since(m.last_heartbeat)
                            > Duration::from_millis(m.session_timeout_ms.max(1000) as u64)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                if !expired.is_empty() {
                    warn!(
                        "broker={} group='{}' expiring {} timed-out member(s)",
                        registry.local().broker_id,
                        group.group_id,
                        expired.len()
                    );
                    for id in expired {
                        if let Some(m) = group.members.remove(&id)
                            && let Some(inst) = m.group_instance_id
                        {
                            group.static_members.remove(&inst);
                        }
                        if group.leader_id == id {
                            group.leader_id.clear();
                        }
                    }
                    if group.members.is_empty() {
                        group.state = GroupState::Empty;
                        group.protocol_name.clear();
                    } else {
                        group.enter_preparing_rebalance(None);
                    }
                    work.snapshots.push(group.snapshot_for_db());
                }
            }
            GroupState::Empty | GroupState::Dead => {}
        }
    }

    work
}

async fn load_persisted_members(
    store: &BrokerMetadataStore,
    group_id: &str,
) -> Result<Vec<PersistedMemberSnapshot>, BrokerError> {
    let rows = sqlx::query(
        "SELECT member_id, group_instance_id, client_id, client_host,
                session_timeout_ms, rebalance_timeout_ms, subscription_meta, assignment
         FROM broker_group_member
         WHERE group_id = ?
         ORDER BY member_id ASC",
    )
    .bind(group_id)
    .fetch_all(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "load broker_group_member rows",
    })?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let sub: Option<Vec<u8>> = r.get("subscription_meta");
            let assign: Option<Vec<u8>> = r.get("assignment");
            PersistedMemberSnapshot {
                member_id: r.get("member_id"),
                group_instance_id: r.get("group_instance_id"),
                client_id: r.get("client_id"),
                client_host: r.get("client_host"),
                session_timeout_ms: r.get("session_timeout_ms"),
                rebalance_timeout_ms: r.get("rebalance_timeout_ms"),
                subscription_meta: Bytes::from(sub.unwrap_or_default()),
                assignment: Bytes::from(assign.unwrap_or_default()),
            }
        })
        .collect())
}

/// Serialize all MySQL snapshot commits per `group_id` and drop superseded snapshots
/// (`snap.state_version <= committed_version`) so concurrent Join/Sync/Leave/sweeper writes
/// never overwrite newer state out of order or trigger InnoDB gap-lock deadlocks (`KBC-003`).
async fn persist_group_snapshot_serialized(
    persist_locks: &PersistLockMap,
    store: &BrokerMetadataStore,
    snap: &PersistedGroupSnapshot,
) -> Result<(), BrokerError> {
    let lock = {
        let mut map = persist_locks.lock();
        map.entry(snap.group_id.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(0u64)))
            .clone()
    };
    let mut committed_version = lock.lock().await;
    if snap.state_version <= *committed_version {
        return Ok(());
    }
    persist_group_snapshot(store, snap).await?;
    *committed_version = snap.state_version;
    Ok(())
}

async fn persist_group_snapshot(
    store: &BrokerMetadataStore,
    snap: &PersistedGroupSnapshot,
) -> Result<(), BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin persist_group_snapshot tx",
    })?;

    sqlx::query(
        "INSERT INTO broker_consumer_group
         (group_id, state, generation_id, protocol_type, protocol_name, leader_id)
         VALUES (?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           state = VALUES(state),
           generation_id = VALUES(generation_id),
           protocol_type = VALUES(protocol_type),
           protocol_name = VALUES(protocol_name),
           leader_id = VALUES(leader_id)",
    )
    .bind(&snap.group_id)
    .bind(snap.state as u8)
    .bind(snap.generation_id)
    .bind(&snap.protocol_type)
    .bind(&snap.protocol_name)
    .bind(&snap.leader_id)
    .execute(&mut *tx)
    .await
    .context(DatabaseSnafu {
        message: "upsert broker_consumer_group",
    })?;

    sqlx::query("DELETE FROM broker_group_member WHERE group_id = ?")
        .bind(&snap.group_id)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "clear broker_group_member",
        })?;

    for m in &snap.members {
        sqlx::query(
            "INSERT INTO broker_group_member
             (group_id, member_id, group_instance_id, client_id, client_host, session_timeout_ms, rebalance_timeout_ms, subscription_meta, assignment)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&snap.group_id)
        .bind(&m.member_id)
        .bind(&m.group_instance_id)
        .bind(&m.client_id)
        .bind(&m.client_host)
        .bind(m.session_timeout_ms)
        .bind(m.rebalance_timeout_ms)
        .bind(m.subscription_meta.as_ref())
        .bind(m.assignment.as_ref())
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "insert broker_group_member",
        })?;
    }

    tx.commit().await.context(DatabaseSnafu {
        message: "commit persist_group_snapshot tx",
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_entry_protocol_selection_and_rebalance() {
        let mut g = GroupEntry::new("g1".to_string(), 0, "consumer".to_string());
        let (tx1, mut rx1) = oneshot::channel();
        let (tx2, mut rx2) = oneshot::channel();
        let now = Instant::now();

        g.members.insert(
            "m1".to_string(),
            MemberState {
                member_id: "m1".to_string(),
                group_instance_id: None,
                client_id: "c1".to_string(),
                client_host: "127.0.0.1".to_string(),
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                protocols: vec![
                    JoinProtocol {
                        name: "cooperative-sticky".to_string(),
                        metadata: Bytes::from_static(b"sub1"),
                    },
                    JoinProtocol {
                        name: "range".to_string(),
                        metadata: Bytes::from_static(b"sub1"),
                    },
                ],
                assignment: Bytes::new(),
                last_heartbeat: now,
                awaiting_join: Some(tx1),
                awaiting_sync: None,
            },
        );
        g.members.insert(
            "m2".to_string(),
            MemberState {
                member_id: "m2".to_string(),
                group_instance_id: None,
                client_id: "c2".to_string(),
                client_host: "127.0.0.1".to_string(),
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                protocols: vec![JoinProtocol {
                    name: "range".to_string(),
                    metadata: Bytes::from_static(b"sub2"),
                }],
                assignment: Bytes::new(),
                last_heartbeat: now,
                awaiting_join: Some(tx2),
                awaiting_sync: None,
            },
        );

        assert!(g.all_members_joined());
        let completion = g.prepare_join_completion().unwrap();
        assert_eq!(completion.snapshot.generation_id, 1);
        assert_eq!(completion.snapshot.protocol_name, "range");
        assert_eq!(completion.snapshot.state, GroupState::CompletingRebalance);
        assert_eq!(completion.snapshot.leader_id, "m1");
        for (tx, out) in completion.deliveries {
            let _ = tx.send(out);
        }

        let out1 = rx1.try_recv().unwrap();
        let out2 = rx2.try_recv().unwrap();
        assert_eq!(out1.error_code, ERR_NONE);
        assert_eq!(out1.members.len(), 2); // leader receives member subscriptions
        assert_eq!(out2.error_code, ERR_NONE);
        assert!(out2.members.is_empty()); // follower receives empty list
    }
}

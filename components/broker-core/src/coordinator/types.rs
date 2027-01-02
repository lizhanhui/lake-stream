use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use partition_client::broker::CoordinatorToken;
use tokio::sync::oneshot;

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

pub(super) struct MemberState {
    pub(super) member_id: String,
    pub(super) group_instance_id: Option<String>,
    pub(super) client_id: String,
    pub(super) client_host: String,
    pub(super) session_timeout_ms: i32,
    pub(super) rebalance_timeout_ms: i32,
    pub(super) protocols: Vec<JoinProtocol>,
    pub(super) assignment: Bytes,
    pub(super) last_heartbeat: Instant,
    pub(super) awaiting_join: Option<oneshot::Sender<JoinGroupOutput>>,
    pub(super) awaiting_sync: Option<oneshot::Sender<SyncGroupOutput>>,
}

impl MemberState {
    pub(super) fn metadata_for_protocol(&self, protocol_name: &str) -> Bytes {
        self.protocols
            .iter()
            .find(|p| p.name == protocol_name)
            .map(|p| p.metadata.clone())
            .unwrap_or_default()
    }

    pub(super) fn supports_protocol(&self, name: &str) -> bool {
        self.protocols.iter().any(|p| p.name == name)
    }

    /// Notify any blocked JoinGroup / SyncGroup waiters that this static member instance was
    /// fenced by a newer incarnation (`KBC-004`).
    pub(super) fn fail_waiters(&mut self, error_code: i16) {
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

pub(super) struct GroupEntry {
    pub(super) group_id: String,
    /// Immutable PM coordinator claim token under which this entry was loaded.
    /// Captured into every [`PersistedGroupSnapshot`] so a paused task from an evicted claim
    /// can never coalesce, advance cursors, publish, or evict a successor claim.
    pub(super) origin_token: Option<CoordinatorToken>,
    pub(super) state: GroupState,
    pub(super) generation_id: i32,
    /// Monotonic local snapshot sequence per loaded `GroupEntry` to prevent out-of-order
    /// concurrent PM snapshot overwrites (`KBC-003`).
    pub(super) state_version: u64,
    pub(super) protocol_type: String,
    pub(super) protocol_name: String,
    pub(super) leader_id: String,
    pub(super) members: HashMap<String, MemberState>,
    /// Members assigned a `member_id` via KIP-394 (`MEMBER_ID_REQUIRED`) awaiting their follow-up JoinGroup.
    pub(super) pending_members: HashMap<String, Instant>,
    /// Static `group_instance_id -> member_id` index.
    pub(super) static_members: HashMap<String, String>,
    pub(super) rebalance_deadline: Option<Instant>,
    pub(super) initial_delay_deadline: Option<Instant>,
    pub(super) sync_deadline: Option<Instant>,
}

/// Join completion payload held until `persist_group_snapshot` commits durably to PM + PS-KV (`KB-003`).
pub(super) struct PendingJoinCompletion {
    pub(super) snapshot: PersistedGroupSnapshot,
    pub(super) deliveries: Vec<(oneshot::Sender<JoinGroupOutput>, JoinGroupOutput)>,
}

impl GroupEntry {
    pub(super) fn new(group_id: String, generation_id: i32, protocol_type: String) -> Self {
        Self {
            group_id,
            origin_token: None,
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

    pub(super) fn candidate_protocols(&self) -> HashSet<String> {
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

    pub(super) fn select_protocol(&self) -> Option<String> {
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

    pub(super) fn all_members_joined(&self) -> bool {
        !self.members.is_empty() && self.members.values().all(|m| m.awaiting_join.is_some())
    }

    pub(super) fn max_rebalance_timeout(&self) -> Duration {
        let ms = self
            .members
            .values()
            .map(|m| m.rebalance_timeout_ms)
            .max()
            .unwrap_or(30_000)
            .clamp(5_000, 300_000);
        Duration::from_millis(ms as u64)
    }

    pub(super) fn cancel_awaiting_syncs(&mut self, error_code: i16) {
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

    pub(super) fn fail_all_waiters(&mut self, error_code: i16) {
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

    pub(super) fn enter_preparing_rebalance(&mut self, initial_delay: Option<Duration>) {
        self.cancel_awaiting_syncs(ERR_REBALANCE_IN_PROGRESS);
        self.state = GroupState::PreparingRebalance;
        let now = Instant::now();
        self.rebalance_deadline = Some(now + self.max_rebalance_timeout());
        self.initial_delay_deadline = initial_delay.map(|d| now + d);
        self.sync_deadline = None;
    }

    /// Prepare `PreparingRebalance -> CompletingRebalance` transition without waking waiters yet.
    ///
    /// Callers MUST durably persist `PendingJoinCompletion.snapshot` to PM + PS-KV BEFORE calling
    /// `deliver_join_completion` (`KB-003`).
    pub(super) fn prepare_join_completion(&mut self) -> Option<PendingJoinCompletion> {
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

    pub(super) fn snapshot_for_db(&mut self) -> PersistedGroupSnapshot {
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
            origin_token: self.origin_token.clone(),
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

pub(super) struct PersistedGroupSnapshot {
    pub(super) group_id: String,
    pub(super) origin_token: Option<CoordinatorToken>,
    pub(super) state_version: u64,
    pub(super) state: GroupState,
    pub(super) generation_id: i32,
    pub(super) protocol_type: String,
    pub(super) protocol_name: String,
    pub(super) leader_id: String,
    pub(super) members: Vec<PersistedMemberSnapshot>,
}

pub(super) struct PersistedMemberSnapshot {
    pub(super) member_id: String,
    pub(super) group_instance_id: Option<String>,
    pub(super) client_id: String,
    pub(super) client_host: String,
    pub(super) session_timeout_ms: i32,
    pub(super) rebalance_timeout_ms: i32,
    pub(super) subscription_meta: Bytes,
    pub(super) assignment: Bytes,
}

pub(super) struct SweepWork {
    pub(super) join_completions: Vec<PendingJoinCompletion>,
    pub(super) snapshots: Vec<PersistedGroupSnapshot>,
}

pub(super) struct PersistCursor {
    pub(super) state_version: u64,
    pub(super) group_version: u64,
    pub(super) offset_revision: u64,
    pub(super) next_persist_seq: u64,
    pub(super) token: Option<CoordinatorToken>,
}

pub(super) type PersistLockMap =
    Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<PersistCursor>>>>>;

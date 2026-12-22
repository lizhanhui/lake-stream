//! One non-expiring pre-prepare obligation, separate from volatile load reports.
use super::{MetadataBackend, MetadataStore, NodeRow};
use common::errors::{InternalSnafu, StorageError};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ATTEMPT_SEQ: AtomicU64 = AtomicU64::new(1);

/// Generate a non-zero attempt identifier that stays unique across restarts.
pub(crate) fn next_attempt_id() -> u64 {
    let ts = common::producer_state::unix_now_ms() & 0x0000_FFFF_FFFF_FFFF;
    let seq = NEXT_ATTEMPT_SEQ.fetch_add(1, Ordering::Relaxed) & 0xFFFF;
    let id = (ts << 16) | seq;
    if id == 0 { 1 } else { id }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Member {
    pub id: String,
    pub addr: String,
    pub incarnation: u64,
}

impl From<&NodeRow> for Member {
    fn from(n: &NodeRow) -> Self {
        Self {
            id: n.node_id.clone(),
            addr: n.addr.clone(),
            incarnation: n.incarnation_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Intent {
    pub attempt_id: u64,
    pub stream: u32,
    pub epoch: u32,
    pub role: u8,
    pub old: Vec<Member>,
    pub desired: Vec<Member>,
    pub origin_leader: String,
    pub origin_generation: u64,
    pub started_ms: u64,
}

impl Intent {
    /// Returns `true` if a different leader or leadership generation is
    /// recovering this intent, in which case stale placement preferences must
    /// be discarded in favor of fresh allocator selection.
    pub fn is_takeover(&self, leader: &str, generation: u64) -> bool {
        self.origin_leader != leader || self.origin_generation != generation
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Fence {
    pub leader: String,
    pub generation: u64,
    pub intent: Intent,
}

/// The committed membership may differ from the proposal after a prepare failure
/// or leadership takeover.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CommitGuard {
    pub fence: Fence,
    pub members: Vec<Member>,
}

impl CommitGuard {
    pub fn matches(&self, sid: u32, epoch: u32, nodes: &[(String, u8)]) -> bool {
        if self.fence.intent.attempt_id == 0
            || self.fence.intent.stream != sid
            || self.fence.intent.epoch != epoch
            || self.members.len() != nodes.len()
        {
            return false;
        }
        for (i, ((addr, role), m)) in nodes.iter().zip(&self.members).enumerate() {
            if *role as usize != i || *addr != m.addr || m.incarnation == 0 {
                return false;
            }
            if self.members[..i]
                .iter()
                .any(|prev| prev.addr == m.addr || prev.id == m.id)
            {
                return false;
            }
        }
        true
    }
}

pub(crate) const SCHEDULE_GUARD_ERR_PREFIX: &str = "schedule fence:";

pub(super) fn invalid(e: impl std::fmt::Display) -> StorageError {
    InternalSnafu {
        message: format!("{SCHEDULE_GUARD_ERR_PREFIX} {e}"),
    }
    .build()
}

pub(crate) fn is_guard_error(err: &StorageError) -> bool {
    matches!(err, StorageError::Internal { message, .. } if message.contains(SCHEDULE_GUARD_ERR_PREFIX) || message.contains("scheduled target changed"))
}

impl MetadataStore {
    pub(crate) async fn schedule_state(
        &self,
        leader: &str,
    ) -> Result<(u64, Option<Intent>), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.schedule_state(leader).await,
            MetadataBackend::Raft(r) => r.schedule_state().await,
        }
    }

    pub(crate) async fn set_schedule_intent(
        &self,
        fence: &Fence,
        clear: bool,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.set_schedule_intent(fence, clear).await,
            MetadataBackend::Raft(r) => r.set_schedule_intent(fence, clear).await,
        }
    }
}

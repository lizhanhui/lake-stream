//! One non-expiring pre-prepare obligation, separate from volatile load reports.
use super::{MetadataBackend, MetadataStore, NodeRow};
use common::errors::{InternalSnafu, StorageError};
use serde::{Deserialize, Serialize};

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
    pub stream: u32,
    pub epoch: u32,
    pub old: Vec<Member>,
    pub desired: Vec<Member>,
    pub started_ms: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Fence {
    pub leader: String,
    pub generation: u64,
    pub intent: Intent,
}

/// The committed membership may differ from the proposal after a prepare failure.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CommitGuard {
    pub fence: Fence,
    pub members: Vec<Member>,
}
impl CommitGuard {
    pub fn matches(&self, sid: u32, epoch: u32, nodes: &[(String, u8)]) -> bool {
        self.fence.intent.stream == sid
            && self.fence.intent.epoch == epoch
            && self.members.len() == nodes.len()
            && nodes
                .iter()
                .zip(&self.members)
                .enumerate()
                .all(|(i, ((addr, role), m))| {
                    *role as usize == i && *addr == m.addr && m.incarnation != 0
                })
    }
}

pub(super) fn invalid(e: impl std::fmt::Display) -> StorageError {
    InternalSnafu {
        message: format!("schedule fence: {e}"),
    }
    .build()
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

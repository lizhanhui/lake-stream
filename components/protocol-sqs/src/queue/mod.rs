mod delivery;
mod directory;
mod keys;
mod payload;
mod policy;
pub(crate) use policy::Policies;
mod receipt;
mod scheduler;
pub(crate) mod settings;
mod stats;
mod store;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broker_kv::{PartitionClient, TableId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

use self::keys::Group;
use self::payload::PayloadLog;
pub(crate) use self::receipt::Tokens;
pub(crate) use self::settings::Spec;
use self::stats::Stats;
use self::store::Version;
use crate::{Error, Result};

pub(crate) struct Store {
    pub(crate) stats: Stats,
    pub(crate) max_in_flight: usize,
    pub(crate) max_live_bytes: u64,
    kv: PartitionClient,
    log: Arc<dyn PayloadLog>,
    table: TableId,
    prefix: Vec<u8>,
    cluster_hash: String,
    region: String,
    clock: Arc<dyn Fn() -> Result<u64> + Send + Sync>,
    tokens: Tokens,
    changes: Mutex<HashMap<Uuid, Arc<PollGroup>>>,
    maintenance: Mutex<scheduler::Checkpoints>,
}

struct PollGroup {
    wake: watch::Sender<()>,
    next: Mutex<Instant>,
}

pub(crate) struct Poller {
    group: Arc<PollGroup>,
    pub(crate) changes: watch::Receiver<()>,
}

impl Poller {
    pub(crate) fn next_probe(&self) -> Instant {
        *self.group.next.lock().unwrap()
    }

    // Only one parked caller does a remote check per interval. No ownership
    // survives cancellation; local publication makes a probe due immediately.
    pub(crate) fn start_probe(&self, now: Instant) -> bool {
        let mut next = self.group.next.lock().unwrap();
        if now < *next {
            return false;
        }
        *next = now + Duration::from_millis(200 + Uuid::new_v4().as_u128() as u64 % 51);
        true
    }
}

#[derive(Clone)]
pub(crate) struct Queue {
    id: Uuid,
    stream: u64,
    dir: Group,
    group: Group,
    pub(crate) name: String,
    pub(crate) generation: u64,
    marker: [u8; 32],
}

impl Queue {
    pub(crate) fn fifo(&self) -> bool {
        self.name.ends_with(".fifo")
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Guard {
    id: Uuid,
    stream: u64,
    marker: [u8; 32],
    open: bool,
    epoch: u64,
    // Aborted topology edits advance the barrier fence, not the routing policy.
    route_epoch: u64,
    frozen: Option<u64>,
    purging: bool,
    target: Option<Uuid>,
    pub generation: u64,
    pub spec: Spec,
    pub created: u64,
    pub modified: u64,
    purged: Option<u64>,
    floor: u64,
}
impl Guard {
    fn cutoff(&self, now: u64) -> u64 {
        self.floor
            .max(now.saturating_sub(self.spec.retention * 1000 + 500))
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Header {
    order: u64,
    live_bytes: u64,
    ready: u64,
    delayed: u64,
    leased: u64,
}
impl Store {
    pub(crate) fn new(
        kv: PartitionClient,
        log: Arc<dyn PayloadLog>,
        table: TableId,
        cluster: &str,
        region: &str,
        clock: Arc<dyn Fn() -> Result<u64> + Send + Sync>,
        tokens: Tokens,
    ) -> Self {
        let prefix = keys::prefix(cluster, region);
        let cluster_hash = Sha256::digest(cluster.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Self {
            stats: Stats::default(),
            max_in_flight: crate::default_max_in_flight(),
            max_live_bytes: crate::default_max_live_bytes(),
            kv,
            log,
            table,
            prefix,
            cluster_hash,
            region: region.into(),
            clock,
            tokens,
            changes: Mutex::default(),
            maintenance: Mutex::default(),
        }
    }
    pub(crate) fn subscribe(&self, q: &Queue) -> Poller {
        let mut watchers = self.changes.lock().unwrap();
        watchers.retain(|_, group| group.wake.receiver_count() != 0);
        let group = watchers.entry(q.id).or_insert_with(|| {
            Arc::new(PollGroup {
                wake: watch::channel(()).0,
                next: Mutex::new(Instant::now()),
            })
        });
        Poller {
            changes: group.wake.subscribe(),
            group: group.clone(),
        }
    }
    fn notify(&self, id: Uuid) {
        if let Some(group) = self.changes.lock().unwrap().get(&id) {
            *group.next.lock().unwrap() = Instant::now();
            group.wake.send_replace(());
        }
    }
    pub(crate) fn now(&self) -> Result<u64> {
        (self.clock)()
    }
    fn directory(&self, account: &str) -> Group {
        Group::directory(self.table, &self.prefix, account)
    }
    fn stream_name(&self, id: Uuid) -> String {
        format!("sqs/v1/{}/{id}/0", self.cluster_hash)
    }
    async fn guard(&self, q: &Queue) -> Result<Version<Guard>> {
        let v = self.control(q).await?;
        if v.value.frozen.is_some() || v.value.purging {
            return Err(Error::ServiceUnavailable);
        }
        Ok(v)
    }
    async fn control(&self, q: &Queue) -> Result<Version<Guard>> {
        let v = self
            .get::<Guard>(q.group.key(b"Q"))
            .await?
            .ok_or(Error::ServiceUnavailable)?;
        if v.value.id != q.id
            || v.value.stream != q.stream
            || v.value.marker != q.marker
            || v.value.spec.fifo != q.fifo()
            || !v.value.open
        {
            return Err(Error::ServiceUnavailable);
        }
        Ok(v)
    }
    pub(crate) async fn current(&self, q: &Queue) -> Result<Guard> {
        Ok(self.guard(q).await?.value)
    }
}

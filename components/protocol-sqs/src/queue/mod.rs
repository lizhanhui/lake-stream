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

use partition_client::{PartitionClient, TableId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

use self::delivery::{QueueCoordinator, Tenant};
use self::keys::Group;
pub(crate) use self::payload::CachedPayloadLog;
use self::payload::PayloadLog;
pub(crate) use self::receipt::Tokens;
pub(crate) use self::settings::Spec;
use self::stats::Stats;
pub(crate) use self::store::Version;
use crate::{Error, Result};

/// Hot-path `[Q, H, F/""]` snapshot fetched in one `kv.multi_get` RPC on a cached queue name.
pub(crate) struct Prefetched {
    pub(crate) guard: Version<Guard>,
    header: Option<Version<Header>>,
    default_tenant: Option<Option<Version<Tenant>>>,
    epoch: u64,
}

impl Prefetched {
    pub(super) fn guard_only(guard: Version<Guard>) -> Self {
        Self {
            guard,
            header: None,
            default_tenant: None,
            epoch: u64::MAX,
        }
    }
}

const VERIFIED_STREAM_TTL: Duration = Duration::from_secs(30);
const MAX_VERIFIED_STREAMS: usize = 16_384;
const MAX_QUEUE_COORDINATORS: usize = 4_096;
const MAX_RESOLVED_NAMES: usize = 16_384;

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
    verified_streams: Mutex<HashMap<(Uuid, u64), Instant>>,
    coordinators: Mutex<HashMap<Uuid, Arc<QueueCoordinator>>>,
    resolved_names: Mutex<HashMap<(String, String), Queue>>,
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
    pub(crate) fn id(&self) -> Uuid {
        self.id
    }

    pub(crate) fn partition_key(&self) -> &partition_client::PartitionKey {
        &self.group.partition
    }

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
            verified_streams: Mutex::default(),
            coordinators: Mutex::default(),
            resolved_names: Mutex::default(),
        }
    }

    pub(super) fn cached_queue(&self, account: &str, name: &str) -> Option<Queue> {
        self.resolved_names
            .lock()
            .unwrap()
            .get(&(account.into(), name.into()))
            .cloned()
    }

    pub(crate) fn cached_queue_info(
        &self,
        account: &str,
        name: &str,
    ) -> Option<(Uuid, u64, partition_client::PartitionKey)> {
        self.resolved_names
            .lock()
            .unwrap()
            .get(&(account.into(), name.into()))
            .map(|q| (q.id, q.generation, q.group.partition.clone()))
    }

    pub(crate) fn evict_queue_cache(&self, account: &str, name: &str) {
        self.evict_queue_name(account, name);
    }

    pub(crate) fn kv(&self) -> &PartitionClient {
        &self.kv
    }

    pub(super) fn cache_queue(&self, account: &str, name: &str, q: &Queue) {
        let mut map = self.resolved_names.lock().unwrap();
        if map.len() >= MAX_RESOLVED_NAMES && !map.contains_key(&(account.into(), name.into())) {
            map.clear();
        }
        map.insert((account.into(), name.into()), q.clone());
    }

    pub(super) fn evict_queue_name(&self, account: &str, name: &str) {
        self.resolved_names
            .lock()
            .unwrap()
            .remove(&(account.into(), name.into()));
    }

    pub(super) async fn verify_stream_cached(&self, q: &Queue) -> Result<()> {
        let name = self.stream_name(q.id);
        if payload::private_queue(&name)? != q.id {
            return Err(Error::ServiceUnavailable);
        }
        let now = Instant::now();
        if let Some(&verified_at) = self.verified_streams.lock().unwrap().get(&(q.id, q.stream))
            && now.saturating_duration_since(verified_at) < VERIFIED_STREAM_TTL
        {
            return Ok(());
        }
        self.log.verify(&name, q.stream).await?;
        let mut cache = self.verified_streams.lock().unwrap();
        if cache.len() >= MAX_VERIFIED_STREAMS && !cache.contains_key(&(q.id, q.stream)) {
            cache.retain(|_, ts| now.saturating_duration_since(*ts) < VERIFIED_STREAM_TTL);
            if cache.len() >= MAX_VERIFIED_STREAMS {
                cache.clear();
            }
        }
        cache.insert((q.id, q.stream), now);
        Ok(())
    }

    pub(super) fn invalidate_stream_cache(&self, queue_id: Uuid, stream: u64) {
        self.verified_streams
            .lock()
            .unwrap()
            .remove(&(queue_id, stream));
    }

    pub(super) fn coordinator(&self, queue_id: Uuid) -> Arc<QueueCoordinator> {
        let mut map = self.coordinators.lock().unwrap();
        if let Some(c) = map.get(&queue_id) {
            return Arc::clone(c);
        }
        if map.len() >= MAX_QUEUE_COORDINATORS {
            map.retain(|_, c| Arc::strong_count(c) > 1);
            if map.len() >= MAX_QUEUE_COORDINATORS {
                map.clear();
            }
        }
        let coord = Arc::new(QueueCoordinator::default());
        map.insert(queue_id, Arc::clone(&coord));
        coord
    }

    pub(super) fn evict_coordinator(&self, queue_id: Uuid) {
        self.coordinators.lock().unwrap().remove(&queue_id);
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
    pub(super) fn validate_control_guard(q: &Queue, v: Version<Guard>) -> Result<Version<Guard>> {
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

    pub(super) fn validate_active_guard(q: &Queue, v: Version<Guard>) -> Result<Version<Guard>> {
        let v = Self::validate_control_guard(q, v)?;
        if v.value.frozen.is_some() || v.value.purging {
            return Err(Error::ServiceUnavailable);
        }
        Ok(v)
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
        Self::validate_control_guard(q, v)
    }
    pub(crate) async fn current(&self, q: &Queue) -> Result<Guard> {
        Ok(self.guard(q).await?.value)
    }
}

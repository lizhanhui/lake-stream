//! Clean-room `AdaptiveTrieGeneralization` (`ATG`) router for LakeStream.
//!
//! Maps an unbounded hierarchical MQTT topic space onto a bounded set of LakeStream `StreamId`s
//! (`atg/{route_hash:016x}`) while enforcing:
//! - `[MQTT-4.7.2-1]` `$`-prefix namespace isolation via two disjoint roots
//! - Exact-before-generalized lookup preserving per-topic FIFO replay order
//! - Atomic MySQL `FOR UPDATE` generalization + lock-free `ArcSwap` RAM snapshots so no topic
//!   can ever split across two streams across stateless broker pods

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;
use client::ClusterClient;
use common::types::{ExtentPolicy, StorageClass, StreamId, TimestampType};
use sha2::{Digest, Sha256};
use snafu::ResultExt;
use sqlx::Row;

use crate::config::BrokerConfig;
use crate::errors::{BrokerError, DatabaseSnafu, InternalSnafu};
use crate::metadata::BrokerMetadataStore;
use crate::routing::TopicFilter;

/// Domain-separated root ID for standard (non-`$`) MQTT topics (`"LSATG_ST"`).
pub const ROOT_STANDARD: u64 = 0x4C53_4154_475F_5354;
/// Domain-separated root ID for `$`-prefixed MQTT topics (`"LSATG_SY"`).
pub const ROOT_DOLLAR: u64 = 0x4C53_4154_475F_5359;

/// Disjoint prefix-trie root namespaces (`[MQTT-4.7.2-1]`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum NamespaceRoot {
    Standard = 0,
    SystemDollar = 1,
}

impl NamespaceRoot {
    #[inline]
    pub fn for_first_segment(first: &str) -> Self {
        if first.starts_with('$') {
            Self::SystemDollar
        } else {
            Self::Standard
        }
    }

    #[inline]
    pub const fn root_node_id(self) -> u64 {
        match self {
            Self::Standard => ROOT_STANDARD,
            Self::SystemDollar => ROOT_DOLLAR,
        }
    }
}

/// Outgoing branch kind stored in `broker_atg_branch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BranchKind {
    ExactSegment = 1,
    GeneralizedWildcard = 2,
    TerminalStream = 3,
}

impl BranchKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::ExactSegment),
            2 => Some(Self::GeneralizedWildcard),
            3 => Some(Self::TerminalStream),
            _ => None,
        }
    }
}

/// Deterministic 64-bit child node / route hash derived via domain-tagged SHA-256.
#[inline]
pub fn derive_child_node_id(parent_node_id: u64, branch_kind: BranchKind, segment: &[u8]) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(b"lakestream.atg.v1");
    hasher.update(parent_node_id.to_be_bytes());
    hasher.update([branch_kind as u8]);
    hasher.update((segment.len() as u32).to_be_bytes());
    hasher.update(segment);
    let digest = hasher.finalize();
    u64::from_be_bytes(digest[0..8].try_into().unwrap())
}

#[derive(Debug, Clone, Default)]
struct AtgNodeView {
    exact_children: HashMap<Box<str>, u64>,
    generalized_child: Option<u64>,
    terminal_stream_id: Option<StreamId>,
}

/// Immutable RAM snapshot of the `AdaptiveTrieGeneralization` prefix trie.
#[derive(Debug, Clone, Default)]
pub struct AtgSnapshot {
    max_epoch: u64,
    nodes: HashMap<u64, AtgNodeView>,
}

impl AtgSnapshot {
    pub fn max_epoch(&self) -> u64 {
        self.max_epoch
    }

    /// Lock-free exact-before-generalized lookup for a concrete `/` topic.
    pub fn resolve_fast(&self, topic: &str) -> Option<StreamId> {
        if topic.is_empty() {
            return None;
        }
        let mut segments = topic.split('/');
        let first = segments.next()?;
        let mut cur = NamespaceRoot::for_first_segment(first).root_node_id();

        for seg in std::iter::once(first).chain(segments) {
            let node = self.nodes.get(&cur)?;
            // Exact-before-generalized rule preserves per-topic FIFO ordering.
            if let Some(&exact_next) = node.exact_children.get(seg) {
                cur = exact_next;
            } else {
                cur = node.generalized_child?;
            }
        }
        self.nodes.get(&cur)?.terminal_stream_id
    }

    /// Expand a subscription [`TopicFilter`] (`+` / `#`) into all matching LakeStream `StreamId`s,
    /// enforcing `[MQTT-4.7.2-1]` `$`-prefix namespace isolation.
    pub fn match_streams(&self, filter: &TopicFilter) -> Vec<StreamId> {
        let levels = filter.levels();
        let Some(first) = levels.first() else {
            return Vec::new();
        };
        let root_id = NamespaceRoot::for_first_segment(first).root_node_id();
        let mut out = HashSet::new();
        self.match_recursive(root_id, levels, 0, &mut out);
        let mut res: Vec<StreamId> = out.into_iter().collect();
        res.sort_by_key(|s| s.0);
        res
    }

    fn match_recursive(
        &self,
        node_id: u64,
        levels: &[String],
        idx: usize,
        out: &mut HashSet<StreamId>,
    ) {
        let Some(node) = self.nodes.get(&node_id) else {
            return;
        };
        if idx >= levels.len() {
            if let Some(sid) = node.terminal_stream_id {
                out.insert(sid);
            }
            return;
        }

        let level = levels[idx].as_str();
        if level == "#" {
            // `#` matches zero or more levels from this node down.
            self.collect_subtree_streams(node_id, out);
            return;
        }
        if level == "+" {
            for &child in node.exact_children.values() {
                self.match_recursive(child, levels, idx + 1, out);
            }
            if let Some(wild) = node.generalized_child {
                self.match_recursive(wild, levels, idx + 1, out);
            }
            return;
        }

        // Literal segment: fan out over BOTH exact branch and generalized `+` branch.
        if let Some(&exact) = node.exact_children.get(level) {
            self.match_recursive(exact, levels, idx + 1, out);
        }
        if let Some(wild) = node.generalized_child {
            self.match_recursive(wild, levels, idx + 1, out);
        }
        // MQTT [4.7.1.2]: "a/b/#" also matches "a/b" when next level is `#`.
        if idx + 1 < levels.len() && levels[idx + 1] == "#" {
            if let Some(&exact) = node.exact_children.get(level) {
                self.collect_subtree_streams(exact, out);
            }
            if let Some(wild) = node.generalized_child {
                self.collect_subtree_streams(wild, out);
            }
        }
    }

    fn collect_subtree_streams(&self, node_id: u64, out: &mut HashSet<StreamId>) {
        let Some(node) = self.nodes.get(&node_id) else {
            return;
        };
        if let Some(sid) = node.terminal_stream_id {
            out.insert(sid);
        }
        for &child in node.exact_children.values() {
            self.collect_subtree_streams(child, out);
        }
        if let Some(wild) = node.generalized_child {
            self.collect_subtree_streams(wild, out);
        }
    }
}

/// Stateless `AdaptiveTrieGeneralization` (`ATG`) router backed by MySQL + `ArcSwap` RAM cache.
pub struct AdaptiveTrieGeneralization {
    store: BrokerMetadataStore,
    cluster_client: Arc<ClusterClient>,
    thresholds: Vec<u32>,
    replication_factor: u8,
    storage_class: StorageClass,
    extent_policy: ExtentPolicy,
    snapshot: ArcSwap<AtgSnapshot>,
}

impl AdaptiveTrieGeneralization {
    pub fn new(
        store: BrokerMetadataStore,
        cluster_client: Arc<ClusterClient>,
        config: &BrokerConfig,
    ) -> Self {
        let thresholds = if config.atg_generalize_thresholds.is_empty() {
            vec![100, 10]
        } else {
            config.atg_generalize_thresholds.clone()
        };
        Self {
            store,
            cluster_client,
            thresholds,
            replication_factor: config.default_replication_factor.max(1),
            storage_class: config.default_storage_class_enum(),
            extent_policy: config.atg_extent_policy(),
            snapshot: ArcSwap::from_pointee(AtgSnapshot::default()),
        }
    }

    #[inline]
    pub fn threshold_for_depth(&self, depth: usize) -> u32 {
        self.thresholds
            .get(depth)
            .copied()
            .unwrap_or_else(|| *self.thresholds.last().unwrap_or(&10))
    }

    /// Return the current immutable snapshot.
    pub fn snapshot(&self) -> Arc<AtgSnapshot> {
        self.snapshot.load_full()
    }

    /// Lock-free hot-path topic -> `StreamId` lookup (~40 ns, 0 DB/RPC).
    #[inline]
    pub fn resolve_fast(&self, topic: &str) -> Option<StreamId> {
        self.snapshot.load().resolve_fast(topic)
    }

    /// Expand a subscription filter into all matching LakeStream `StreamId`s from RAM.
    pub fn match_streams(&self, filter: &TopicFilter) -> Vec<StreamId> {
        self.snapshot.load().match_streams(filter)
    }

    /// Reload the RAM snapshot if the local `max_epoch` is behind `min_epoch`.
    pub async fn reload_if_behind(&self, min_epoch: u64) -> Result<(), BrokerError> {
        if self.snapshot.load().max_epoch >= min_epoch {
            return Ok(());
        }
        self.reload().await
    }

    /// Atomically reload the full prefix trie snapshot from MySQL.
    pub async fn reload(&self) -> Result<(), BrokerError> {
        let mut tx = self.store.pool().begin().await.context(DatabaseSnafu {
            message: "begin atg reload snapshot tx",
        })?;

        let stream_rows = sqlx::query("SELECT route_hash, stream_id FROM broker_atg_stream")
            .fetch_all(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "load broker_atg_stream",
            })?;
        let mut route_to_stream: HashMap<u64, StreamId> = HashMap::with_capacity(stream_rows.len());
        for r in stream_rows {
            let route_hash: u64 = r.get("route_hash");
            let sid: u32 = r.get("stream_id");
            route_to_stream.insert(route_hash, StreamId(sid));
        }

        let branch_rows = sqlx::query(
            "SELECT atg_epoch, parent_node_id, branch_kind, segment, child_node_id
             FROM broker_atg_branch
             ORDER BY atg_epoch ASC",
        )
        .fetch_all(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "load broker_atg_branch",
        })?;
        tx.commit().await.context(DatabaseSnafu {
            message: "commit atg reload snapshot tx",
        })?;

        let mut max_epoch = 0u64;
        let mut nodes: HashMap<u64, AtgNodeView> = HashMap::new();

        for r in branch_rows {
            let epoch: u64 = r.get("atg_epoch");
            max_epoch = max_epoch.max(epoch);
            let parent_id: u64 = r.get("parent_node_id");
            let kind_raw: u8 = r.get("branch_kind");
            let seg_bytes: Vec<u8> = r.get("segment");
            let child_id: u64 = r.get("child_node_id");

            let Some(kind) = BranchKind::from_u8(kind_raw) else {
                continue;
            };
            let entry = nodes.entry(parent_id).or_default();
            match kind {
                BranchKind::ExactSegment => {
                    if let Ok(seg) = String::from_utf8(seg_bytes) {
                        entry.exact_children.insert(seg.into_boxed_str(), child_id);
                    }
                }
                BranchKind::GeneralizedWildcard => {
                    entry.generalized_child = Some(child_id);
                }
                BranchKind::TerminalStream => {
                    if let Some(&sid) = route_to_stream.get(&child_id) {
                        entry.terminal_stream_id = Some(sid);
                    }
                }
            }
        }

        self.snapshot
            .store(Arc::new(AtgSnapshot { max_epoch, nodes }));
        Ok(())
    }

    /// Resolve `topic` to its canonical `StreamId`, provisioning trie branches and the backing
    /// LakeStream `atg/{route_hash:016x}` stream on cold miss.
    ///
    /// Returns `(stream_id, Some(new_atg_epoch))` if MySQL state advanced so callers can notify
    /// peers via `MeshMsg::AtgAdvance`.
    pub async fn resolve_or_generalize(
        &self,
        topic: &str,
    ) -> Result<(StreamId, Option<u64>), BrokerError> {
        if let Some(sid) = self.resolve_fast(topic) {
            return Ok((sid, None));
        }
        self.resolve_or_generalize_slow(topic).await
    }

    async fn resolve_or_generalize_slow(
        &self,
        topic: &str,
    ) -> Result<(StreamId, Option<u64>), BrokerError> {
        let segments: Vec<&str> = topic.split('/').collect();
        let Some(&first) = segments.first() else {
            return crate::errors::InvalidTopicSnafu {
                message: "topic cannot be empty",
            }
            .fail();
        };

        let ns = NamespaceRoot::for_first_segment(first);
        let mut cur_node = ns.root_node_id();
        let mut pattern_parts: Vec<&str> = Vec::with_capacity(segments.len());
        let mut max_committed_epoch = 0u64;

        // Walk/create each trie level in serialized per-parent MySQL transactions so
        // `is_generalized = 1` and the triggering `ExactSegment` always commit atomically.
        for (depth, &seg) in segments.iter().enumerate() {
            let (next_node, used_wildcard, tx_epoch) =
                self.step_level_tx(cur_node, ns, depth as u16, seg).await?;
            cur_node = next_node;
            pattern_parts.push(if used_wildcard { "+" } else { seg });
            max_committed_epoch = max_committed_epoch.max(tx_epoch);
        }

        let route_hash = derive_child_node_id(cur_node, BranchKind::TerminalStream, b"");
        let route_pattern = pattern_parts.join("/");

        // Fast check if stream already registered for this terminal route_hash.
        if let Some(existing_sid) = self.lookup_stream_db(route_hash).await? {
            let terminal_epoch = self.ensure_terminal_branch_tx(cur_node, route_hash).await?;
            max_committed_epoch = max_committed_epoch.max(terminal_epoch);
            self.reload().await?;
            return Ok((existing_sid, Some(max_committed_epoch)));
        }

        // Provision a density-tuned LakeStream stream (`atg/{route_hash:016x}`).
        // Two brokers can miss `broker_atg_stream` together and both call CreateStream
        // for this deterministic name. The loser gets `StorageError::StreamAlreadyExists`
        // and adopts the winner's stream once its initial extent is `primary_ready`.
        let stream_name = format!("atg/{route_hash:016x}");
        let created_sid = self.provision_atg_stream(&stream_name).await?;

        let (final_sid, won_race, terminal_epoch) = self
            .register_stream_and_terminal_tx(cur_node, route_hash, created_sid, &route_pattern)
            .await?;
        max_committed_epoch = max_committed_epoch.max(terminal_epoch);

        if !won_race && final_sid != created_sid {
            let _ = self.cluster_client.delete_stream(created_sid).await;
        }

        self.reload().await?;
        Ok((final_sid, Some(max_committed_epoch)))
    }

    async fn step_level_tx(
        &self,
        parent_node_id: u64,
        ns: NamespaceRoot,
        depth: u16,
        segment: &str,
    ) -> Result<(u64, bool /* used_wildcard */, u64 /* epoch */), BrokerError> {
        for attempt in 0..8u32 {
            match self
                .step_level_tx_once(parent_node_id, ns, depth, segment)
                .await
            {
                Ok(res) => return Ok(res),
                Err(e) if is_retryable_mysql_lock_error(&e) && attempt < 7 => {
                    tokio::time::sleep(std::time::Duration::from_millis(5 * (attempt as u64 + 1)))
                        .await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn step_level_tx_once(
        &self,
        parent_node_id: u64,
        ns: NamespaceRoot,
        depth: u16,
        segment: &str,
    ) -> Result<(u64, bool /* used_wildcard */, u64 /* epoch */), BrokerError> {
        // Acquire the exclusive `FOR UPDATE` lock FIRST (avoiding the classic InnoDB `S -> X`
        // lock-upgrade deadlock caused by running `INSERT IGNORE` before `SELECT ... FOR UPDATE`
        // inside the same transaction). Only if the parent row does not yet exist do we create it
        // via autocommit `INSERT IGNORE` outside the locking transaction and retry the lock.
        let mut tx = self.store.pool().begin().await.context(DatabaseSnafu {
            message: "begin atg step_level tx",
        })?;

        let row = match sqlx::query(
            "SELECT exact_child_count, is_generalized
             FROM broker_atg_node
             WHERE node_id = ?
             FOR UPDATE",
        )
        .bind(parent_node_id)
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lock parent broker_atg_node",
        })? {
            Some(row) => row,
            None => {
                drop(tx);
                sqlx::query(
                    "INSERT IGNORE INTO broker_atg_node
                     (node_id, namespace_root, depth, exact_child_count, is_generalized)
                     VALUES (?, ?, ?, 0, 0)",
                )
                .bind(parent_node_id)
                .bind(ns as u8)
                .bind(depth)
                .execute(self.store.pool())
                .await
                .context(DatabaseSnafu {
                    message: "ensure parent broker_atg_node",
                })?;

                tx = self.store.pool().begin().await.context(DatabaseSnafu {
                    message: "begin atg step_level tx after parent insert",
                })?;
                sqlx::query(
                    "SELECT exact_child_count, is_generalized
                     FROM broker_atg_node
                     WHERE node_id = ?
                     FOR UPDATE",
                )
                .bind(parent_node_id)
                .fetch_one(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "lock parent broker_atg_node",
                })?
            }
        };
        let exact_count: u32 = row.get("exact_child_count");
        let is_generalized: i8 = row.get("is_generalized");

        // 1. Exact-before-generalized check inside the locked critical section.
        if let Some(exact_row) = sqlx::query(
            "SELECT child_node_id, atg_epoch
             FROM broker_atg_branch
             WHERE parent_node_id = ? AND branch_kind = ? AND segment = ?",
        )
        .bind(parent_node_id)
        .bind(BranchKind::ExactSegment as u8)
        .bind(segment.as_bytes())
        .fetch_optional(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "lookup exact atg branch",
        })? {
            let child_id: u64 = exact_row.get("child_node_id");
            let epoch: u64 = exact_row.get("atg_epoch");
            tx.commit().await.context(DatabaseSnafu {
                message: "commit exact hit tx",
            })?;
            return Ok((child_id, false, epoch));
        }

        // 2. Already generalized: route unseen sibling through GeneralizedWildcard.
        if is_generalized != 0 {
            let wild_child =
                derive_child_node_id(parent_node_id, BranchKind::GeneralizedWildcard, b"+");
            let epoch = ensure_branch_row(
                &mut tx,
                parent_node_id,
                BranchKind::GeneralizedWildcard,
                b"+",
                wild_child,
            )
            .await?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit generalized hit tx",
            })?;
            return Ok((wild_child, true, epoch));
        }

        // 3. Not yet generalized: consult cardinality threshold.
        let threshold = self.threshold_for_depth(depth as usize);
        if threshold == 0 {
            let wild_child =
                derive_child_node_id(parent_node_id, BranchKind::GeneralizedWildcard, b"+");
            let epoch = ensure_branch_row(
                &mut tx,
                parent_node_id,
                BranchKind::GeneralizedWildcard,
                b"+",
                wild_child,
            )
            .await?;
            sqlx::query("UPDATE broker_atg_node SET is_generalized = 1 WHERE node_id = ?")
                .bind(parent_node_id)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "mark broker_atg_node generalized",
                })?;
            tx.commit().await.context(DatabaseSnafu {
                message: "commit immediate generalization tx",
            })?;
            return Ok((wild_child, true, epoch));
        }

        // 4. Insert ExactSegment and atomically generalize if exact_count + 1 >= threshold.
        let exact_child =
            derive_child_node_id(parent_node_id, BranchKind::ExactSegment, segment.as_bytes());
        let mut epoch = ensure_branch_row(
            &mut tx,
            parent_node_id,
            BranchKind::ExactSegment,
            segment.as_bytes(),
            exact_child,
        )
        .await?;
        let new_count = exact_count.saturating_add(1);
        let generalize_now = new_count >= threshold;
        if generalize_now {
            let wild_child =
                derive_child_node_id(parent_node_id, BranchKind::GeneralizedWildcard, b"+");
            let wild_epoch = ensure_branch_row(
                &mut tx,
                parent_node_id,
                BranchKind::GeneralizedWildcard,
                b"+",
                wild_child,
            )
            .await?;
            epoch = epoch.max(wild_epoch);
        }

        sqlx::query(
            "UPDATE broker_atg_node
             SET exact_child_count = ?, is_generalized = ?
             WHERE node_id = ?",
        )
        .bind(new_count)
        .bind(if generalize_now { 1i8 } else { 0i8 })
        .bind(parent_node_id)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "update broker_atg_node count",
        })?;

        tx.commit().await.context(DatabaseSnafu {
            message: "commit exact segment insert tx",
        })?;
        Ok((exact_child, false, epoch))
    }

    /// Create `stream_name`, or adopt the stream a peer already inserted under that unique name.
    async fn provision_atg_stream(&self, stream_name: &str) -> Result<StreamId, BrokerError> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(2500);
        for outer in 0..8u32 {
            match self
                .cluster_client
                .create_stream_with_timestamp_type(
                    stream_name,
                    self.replication_factor,
                    self.storage_class,
                    TimestampType::CreateTime,
                    self.extent_policy,
                )
                .await
            {
                Ok((sid, _, _, _)) => return Ok(sid),
                Err(common::errors::StorageError::StreamAlreadyExists { .. }) => {
                    // Winner inserted `stream_name` first. Poll `describe_stream_by_name`
                    // directly while the winner finishes `register_epoch_replicas`
                    // (`primary_ready = 0` returns `UnknownStream { stream_id != 0 }`) without
                    // spamming duplicate `CreateStream` RPCs. Only retry `CreateStream` if the
                    // stream name disappears (`stream_id == 0`, meaning the winner rolled back).
                    let mut poll_step = 0u64;
                    loop {
                        match self
                            .cluster_client
                            .describe_stream_by_name(stream_name)
                            .await
                        {
                            Ok(sid) => return Ok(sid),
                            Err(common::errors::StorageError::UnknownStream {
                                stream_id: StreamId(0),
                                ..
                            }) => {
                                // Winner rolled back and deleted the stream name — retry CreateStream.
                                break;
                            }
                            Err(common::errors::StorageError::UnknownStream { .. }) => {
                                // Stream row exists with `primary_ready = 0`; wait for replicas.
                                if tokio::time::Instant::now() >= deadline {
                                    break;
                                }
                                poll_step = poll_step.saturating_add(1);
                                let wait =
                                    std::time::Duration::from_millis((10 * poll_step).min(50));
                                tokio::time::sleep(wait).await;
                            }
                            Err(e) => return Err(e.into()),
                        }
                    }
                    if tokio::time::Instant::now() >= deadline {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10 * (outer as u64 + 1)))
                        .await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        InternalSnafu {
            message: format!(
                "timed out adopting existing ATG stream {stream_name} after duplicate CreateStream"
            ),
        }
        .fail()
    }

    async fn lookup_stream_db(&self, route_hash: u64) -> Result<Option<StreamId>, BrokerError> {
        let row = sqlx::query("SELECT stream_id FROM broker_atg_stream WHERE route_hash = ?")
            .bind(route_hash)
            .fetch_optional(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "lookup broker_atg_stream",
            })?;
        Ok(row.map(|r| StreamId(r.get::<u32, _>("stream_id"))))
    }

    async fn ensure_terminal_branch_tx(
        &self,
        parent_node_id: u64,
        route_hash: u64,
    ) -> Result<u64, BrokerError> {
        for attempt in 0..8u32 {
            let res: Result<u64, BrokerError> = async {
                let mut tx = self.store.pool().begin().await.context(DatabaseSnafu {
                    message: "begin atg terminal branch tx",
                })?;
                let epoch = ensure_branch_row(
                    &mut tx,
                    parent_node_id,
                    BranchKind::TerminalStream,
                    b"",
                    route_hash,
                )
                .await?;
                tx.commit().await.context(DatabaseSnafu {
                    message: "commit atg terminal branch tx",
                })?;
                Ok(epoch)
            }
            .await;
            match res {
                Ok(epoch) => return Ok(epoch),
                Err(e) if is_retryable_mysql_lock_error(&e) && attempt < 7 => {
                    tokio::time::sleep(std::time::Duration::from_millis(5 * (attempt as u64 + 1)))
                        .await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn register_stream_and_terminal_tx(
        &self,
        parent_node_id: u64,
        route_hash: u64,
        candidate_stream_id: StreamId,
        route_pattern: &str,
    ) -> Result<(StreamId, bool /* won_race */, u64 /* epoch */), BrokerError> {
        for attempt in 0..8u32 {
            let res: Result<(StreamId, bool, u64), BrokerError> = async {
                let mut tx = self.store.pool().begin().await.context(DatabaseSnafu {
                    message: "begin atg register stream tx",
                })?;

                let inserted = sqlx::query(
                    "INSERT IGNORE INTO broker_atg_stream (route_hash, stream_id, route_pattern)
                     VALUES (?, ?, ?)",
                )
                .bind(route_hash)
                .bind(candidate_stream_id.0)
                .bind(route_pattern)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "insert broker_atg_stream",
                })?;
                let won_race = inserted.rows_affected() > 0;

                let final_sid = if won_race {
                    candidate_stream_id
                } else {
                    let row =
                        sqlx::query("SELECT stream_id FROM broker_atg_stream WHERE route_hash = ?")
                            .bind(route_hash)
                            .fetch_one(&mut *tx)
                            .await
                            .context(DatabaseSnafu {
                                message: "fetch winning broker_atg_stream",
                            })?;
                    StreamId(row.get::<u32, _>("stream_id"))
                };

                let epoch = ensure_branch_row(
                    &mut tx,
                    parent_node_id,
                    BranchKind::TerminalStream,
                    b"",
                    route_hash,
                )
                .await?;

                tx.commit().await.context(DatabaseSnafu {
                    message: "commit atg register stream tx",
                })?;
                Ok((final_sid, won_race, epoch))
            }
            .await;
            match res {
                Ok(out) => return Ok(out),
                Err(e) if is_retryable_mysql_lock_error(&e) && attempt < 7 => {
                    tokio::time::sleep(std::time::Duration::from_millis(5 * (attempt as u64 + 1)))
                        .await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }
}

/// Returns `true` for transient MySQL InnoDB lock errors (`1213` deadlock, `1205` lock wait timeout)
/// that should be retried cleanly by transaction loops.
fn is_retryable_mysql_lock_error(err: &BrokerError) -> bool {
    if let BrokerError::Database { error, .. } = err
        && let Some(db_err) = error.as_database_error()
    {
        return matches!(
            db_err.code().as_deref(),
            Some("1213") | Some("1205") | Some("40001")
        );
    }
    false
}

async fn ensure_branch_row(
    tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    parent_node_id: u64,
    kind: BranchKind,
    segment: &[u8],
    child_node_id: u64,
) -> Result<u64, BrokerError> {
    sqlx::query(
        "INSERT IGNORE INTO broker_atg_branch
         (parent_node_id, branch_kind, segment, child_node_id)
         VALUES (?, ?, ?, ?)",
    )
    .bind(parent_node_id)
    .bind(kind as u8)
    .bind(segment)
    .bind(child_node_id)
    .execute(&mut **tx)
    .await
    .context(DatabaseSnafu {
        message: "insert broker_atg_branch",
    })?;

    let row = sqlx::query(
        "SELECT atg_epoch FROM broker_atg_branch
         WHERE parent_node_id = ? AND branch_kind = ? AND segment = ?",
    )
    .bind(parent_node_id)
    .bind(kind as u8)
    .bind(segment)
    .fetch_one(&mut **tx)
    .await
    .context(DatabaseSnafu {
        message: "select broker_atg_branch epoch",
    })?;
    Ok(row.get("atg_epoch"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pure in-memory simulator of the `AdaptiveTrieGeneralization` algorithm verifying
    /// threshold generalization, exact-before-generalized ordering, `$` isolation, and
    /// wildcard filter-to-stream expansion.
    struct InMemoryAtgModel {
        thresholds: Vec<u32>,
        next_stream_id: u32,
        snap: AtgSnapshot,
        generalized: HashSet<u64>,
    }

    impl InMemoryAtgModel {
        fn new(thresholds: Vec<u32>) -> Self {
            Self {
                thresholds,
                next_stream_id: 1,
                snap: AtgSnapshot::default(),
                generalized: HashSet::new(),
            }
        }

        fn threshold(&self, depth: usize) -> u32 {
            self.thresholds
                .get(depth)
                .copied()
                .unwrap_or(*self.thresholds.last().unwrap())
        }

        fn route(&mut self, topic: &str) -> StreamId {
            if let Some(sid) = self.snap.resolve_fast(topic) {
                return sid;
            }
            let segs: Vec<&str> = topic.split('/').collect();
            let mut cur = NamespaceRoot::for_first_segment(segs[0]).root_node_id();
            for (depth, &seg) in segs.iter().enumerate() {
                let thresh = self.threshold(depth);
                let node = self.snap.nodes.entry(cur).or_default();
                if let Some(&exact) = node.exact_children.get(seg) {
                    cur = exact;
                    continue;
                }
                if self.generalized.contains(&cur) {
                    cur = node.generalized_child.expect("generalized child exists");
                    continue;
                }
                if thresh == 0 {
                    let wild = derive_child_node_id(cur, BranchKind::GeneralizedWildcard, b"+");
                    node.generalized_child = Some(wild);
                    self.generalized.insert(cur);
                    cur = wild;
                } else {
                    let exact = derive_child_node_id(cur, BranchKind::ExactSegment, seg.as_bytes());
                    node.exact_children.insert(seg.into(), exact);
                    if node.exact_children.len() as u32 >= thresh {
                        let wild = derive_child_node_id(cur, BranchKind::GeneralizedWildcard, b"+");
                        node.generalized_child = Some(wild);
                        self.generalized.insert(cur);
                    }
                    cur = exact;
                }
            }
            let term = self.snap.nodes.entry(cur).or_default();
            if let Some(sid) = term.terminal_stream_id {
                sid
            } else {
                let sid = StreamId(self.next_stream_id);
                self.next_stream_id += 1;
                term.terminal_stream_id = Some(sid);
                sid
            }
        }
    }

    #[test]
    fn threshold_generalization_bounds_stream_count_and_preserves_exact_first() {
        let mut model = InMemoryAtgModel::new(vec![100, 3]);
        // First 3 devices get their own exact streams; 3rd triggers generalization for future ones.
        let s0 = model.route("sensors/dev-0/temp");
        let s1 = model.route("sensors/dev-1/temp");
        let s2 = model.route("sensors/dev-2/temp");
        assert_ne!(s0, s1);
        assert_ne!(s1, s2);

        // Next 500 unseen devices collapse onto a single generalized stream.
        let s3 = model.route("sensors/dev-3/temp");
        assert_ne!(s3, s0);
        for i in 4..500 {
            let si = model.route(&format!("sensors/dev-{i}/temp"));
            assert_eq!(si, s3, "device {i} must map to generalized stream");
        }
        assert_eq!(model.next_stream_id - 1, 4);

        // Exact-before-generalized invariant: pre-threshold devices stay on their original streams.
        assert_eq!(model.route("sensors/dev-0/temp"), s0);
        assert_eq!(model.route("sensors/dev-1/temp"), s1);
        assert_eq!(model.route("sensors/dev-2/temp"), s2);

        // Wildcard expansion returns all 4 streams; exact filter for dev-0 returns dev-0 + generalized.
        let all = model
            .snap
            .match_streams(&TopicFilter::parse("sensors/+/temp").unwrap());
        assert_eq!(all, vec![s0, s1, s2, s3]);

        let single = model
            .snap
            .match_streams(&TopicFilter::parse("sensors/dev-0/temp").unwrap());
        assert_eq!(single, vec![s0, s3]);

        let unseen = model
            .snap
            .match_streams(&TopicFilter::parse("sensors/dev-999/temp").unwrap());
        assert_eq!(unseen, vec![s3]);
    }

    #[test]
    fn dollar_namespace_isolation_enforced() {
        let mut model = InMemoryAtgModel::new(vec![10, 10]);
        let normal = model.route("devices/v1/status");
        let sys = model.route("$SYS/broker/clients");

        assert_eq!(
            model.snap.match_streams(&TopicFilter::parse("#").unwrap()),
            vec![normal]
        );
        assert_eq!(
            model
                .snap
                .match_streams(&TopicFilter::parse("+/broker/clients").unwrap()),
            Vec::<StreamId>::new()
        );
        assert_eq!(
            model
                .snap
                .match_streams(&TopicFilter::parse("$SYS/#").unwrap()),
            vec![sys]
        );
    }
}

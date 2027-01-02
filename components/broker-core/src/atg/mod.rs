//! Clean-room `AdaptiveTrieGeneralization` (`ATG`) router backed by Partition Manager +
//! `ArcSwap` RAM snapshots.

mod snapshot;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;

use arc_swap::ArcSwap;
use client::ClusterClient;
use common::types::{ExtentPolicy, StorageClass, StreamId, TimestampType};
use partition_client::broker::{
    AtgStreamSpec, AtgStreamState, BrokerMutation, BrokerQuery, BrokerResult, TopicExtentPolicy,
};

use self::snapshot::AtgNodeView;
pub use self::snapshot::{
    AtgSnapshot, BranchKind, NamespaceRoot, ROOT_DOLLAR, ROOT_STANDARD, derive_child_node_id,
};
use crate::config::BrokerConfig;
use crate::errors::{BrokerError, MetadataSnafu};
use crate::metadata::BrokerMetadataStore;
use crate::routing::TopicFilter;

/// Stateless `AdaptiveTrieGeneralization` (`ATG`) router backed by PM + `ArcSwap` RAM cache.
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
        thresholds: Vec<u32>,
    ) -> Self {
        let thresholds = if thresholds.is_empty() {
            vec![100, 10]
        } else {
            thresholds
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
        partition_client::broker::algo::atg_threshold_for_depth(&self.thresholds, depth)
    }

    pub fn snapshot(&self) -> Arc<AtgSnapshot> {
        self.snapshot.load_full()
    }

    #[inline]
    pub fn resolve_fast(&self, topic: &str) -> Option<StreamId> {
        self.snapshot.load().resolve_fast(topic)
    }

    pub fn match_streams(&self, filter: &TopicFilter) -> Vec<StreamId> {
        self.snapshot.load().match_streams(filter)
    }

    pub async fn reload_if_behind(&self, min_epoch: u64) -> Result<(), BrokerError> {
        if self.snapshot.load().max_epoch >= min_epoch {
            return Ok(());
        }
        self.reload().await
    }

    /// Atomically reload the full prefix trie snapshot from PM at a pinned `read_epoch`.
    pub async fn reload(&self) -> Result<(), BrokerError> {
        let mut nodes: HashMap<u64, AtgNodeView> = HashMap::new();
        let mut cursor = None;
        let mut max_epoch = 0u64;

        loop {
            match self
                .store
                .query(BrokerQuery::ReadAtgPage { cursor })
                .await?
            {
                BrokerResult::AtgPage(page) => {
                    max_epoch = max_epoch.max(page.read_epoch);
                    for entry in page.entries {
                        max_epoch = max_epoch.max(entry.atg_epoch);
                        let view = nodes.entry(entry.parent_node_id).or_default();
                        match entry.branch_kind {
                            BranchKind::ExactSegment => {
                                view.exact_children
                                    .insert(entry.segment.into_boxed_str(), entry.child_node_id);
                            }
                            BranchKind::GeneralizedWildcard => {
                                view.generalized_child = Some(entry.child_node_id);
                            }
                            BranchKind::TerminalStream => {
                                if let Some(sid) = entry.terminal_stream_id {
                                    view.terminal_stream_id = Some(StreamId(sid));
                                }
                            }
                        }
                    }
                    cursor = page.next;
                    if cursor.is_none() {
                        break;
                    }
                }
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected ReadAtgPage reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }

        self.snapshot
            .store(Arc::new(AtgSnapshot { max_epoch, nodes }));
        Ok(())
    }

    /// Resolve `topic` to its canonical `StreamId`, provisioning trie branches and the backing
    /// LakeStream `atg/{route_hash:016x}` stream on cold miss.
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

        for (depth, &seg) in segments.iter().enumerate() {
            let (res, _) = self
                .store
                .mutate_registered(BrokerMutation::StepAtg {
                    parent_node_id: cur_node,
                    namespace: ns,
                    depth: depth as u16,
                    segment: seg.to_owned(),
                })
                .await?;
            let step = match res {
                BrokerResult::StepAtg(s) => s,
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected StepAtg reply: {other:?}"),
                    }
                    .fail();
                }
            };
            cur_node = step.child_node_id;
            pattern_parts.push(if step.used_wildcard { "+" } else { seg });
            max_committed_epoch = max_committed_epoch.max(step.atg_epoch);
        }

        let route_hash = derive_child_node_id(cur_node, BranchKind::TerminalStream, b"");
        let route_pattern = pattern_parts.join("/");
        let spec = AtgStreamSpec {
            replication_factor: self.replication_factor,
            storage_class: self.storage_class.as_u8(),
            timestamp_type: TimestampType::CreateTime.as_u8(),
            extent_policy: TopicExtentPolicy {
                min_capacity: self.extent_policy.min_capacity,
                max_capacity: self.extent_policy.max_capacity,
                cache: self.extent_policy.cache > 0,
                scale_factor: u16::from(self.extent_policy.scale_factor),
                enable_extent_pool: self.extent_policy.enable_extent_pool,
            },
        };

        let (begin_res, _) = self
            .store
            .mutate_registered(BrokerMutation::BeginAtgStream {
                parent_node_id: cur_node,
                route_hash,
                route_pattern,
                spec,
            })
            .await?;
        let begin = match begin_res {
            BrokerResult::BeginAtgStream(b) => b,
            other => {
                return MetadataSnafu {
                    message: format!("unexpected BeginAtgStream reply: {other:?}"),
                }
                .fail();
            }
        };

        if begin.state == AtgStreamState::Ready
            && let Some(existing_sid) = begin.stream_id
        {
            self.reload().await?;
            return Ok((StreamId(existing_sid), Some(max_committed_epoch)));
        }

        let stream_name = format!("atg/{route_hash:016x}");
        let created_sid = self.provision_atg_stream(&stream_name).await?;

        let (pub_res, _) = self
            .store
            .mutate_registered(BrokerMutation::PublishAtgStream {
                parent_node_id: cur_node,
                route_hash,
                stream_id: created_sid.0,
            })
            .await?;
        let published = match pub_res {
            BrokerResult::PublishAtgStream(p) => p,
            other => {
                return MetadataSnafu {
                    message: format!("unexpected PublishAtgStream reply: {other:?}"),
                }
                .fail();
            }
        };
        max_committed_epoch = max_committed_epoch.max(published.atg_epoch);

        if !published.won_race && published.stream_id != created_sid.0 {
            let _ = self.cluster_client.delete_stream(created_sid).await;
        }

        self.reload().await?;
        Ok((StreamId(published.stream_id), Some(max_committed_epoch)))
    }

    async fn provision_atg_stream(&self, stream_name: &str) -> Result<StreamId, BrokerError> {
        match self
            .cluster_client
            .create_stream(
                stream_name,
                self.replication_factor,
                self.storage_class,
                TimestampType::CreateTime,
                self.extent_policy,
            )
            .await
        {
            Ok(sid) => Ok(sid),
            Err(common::errors::StorageError::StreamAlreadyExists { .. }) => {
                let (sid, desc_spec) = self
                    .cluster_client
                    .describe_stream_spec_by_name(stream_name)
                    .await?;
                if let Some(ds) = desc_spec
                    && (ds.replication_factor != self.replication_factor
                        || ds.storage_class != self.storage_class
                        || ds.timestamp_type != TimestampType::CreateTime)
                {
                    return MetadataSnafu {
                        message: format!(
                            "conflicting existing SM stream spec for ATG stream '{stream_name}'"
                        ),
                    }
                    .fail();
                }
                Ok(sid)
            }
            Err(e) => Err(e.into()),
        }
    }
}

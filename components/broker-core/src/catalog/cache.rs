//! Stale-while-revalidate topic catalog cache with generation-guarded background refresh.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use quanta::Instant;
use uuid::Uuid;

use super::TopicInfo;

#[derive(Clone)]
pub(super) struct CacheEntry {
    pub(super) info: Arc<TopicInfo>,
    pub(super) inserted_at: Instant,
    pub(super) refreshing: Arc<AtomicBool>,
}

pub(super) struct ResetBoolOnDrop(pub(super) Arc<AtomicBool>);

impl Drop for ResetBoolOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Default)]
pub(super) struct CatalogCache {
    /// Incremented on every explicit mutation/invalidation so an in-flight
    /// background refresh cannot resurrect a deleted topic or overwrite newer data.
    pub(super) generation: u64,
    pub(super) by_name: HashMap<String, CacheEntry>,
    pub(super) by_id: HashMap<Uuid, CacheEntry>,
}

impl CatalogCache {
    pub(super) fn insert_entry(
        &mut self,
        info: Arc<TopicInfo>,
        now: Instant,
        bump_generation: bool,
    ) {
        if bump_generation {
            self.generation = self.generation.wrapping_add(1);
        }
        let refreshing = Arc::new(AtomicBool::new(false));
        let entry = CacheEntry {
            info: Arc::clone(&info),
            inserted_at: now,
            refreshing,
        };
        self.by_name.insert(info.name.clone(), entry.clone());
        self.by_id.insert(info.topic_id, entry);
    }

    pub(super) fn apply_background_refresh(
        &mut self,
        start_gen: u64,
        key_name: Option<&str>,
        key_id: Option<Uuid>,
        result: Result<Option<Arc<TopicInfo>>, ()>,
        now: Instant,
    ) {
        if self.generation != start_gen {
            return;
        }
        match result {
            Ok(Some(info)) => {
                self.insert_entry(info, now, false);
            }
            Ok(None) => {
                self.generation = self.generation.wrapping_add(1);
                if let Some(name) = key_name
                    && let Some(prev) = self.by_name.remove(name)
                {
                    self.by_id.remove(&prev.info.topic_id);
                }
                if let Some(id) = key_id
                    && let Some(prev) = self.by_id.remove(&id)
                {
                    self.by_name.remove(&prev.info.name);
                }
            }
            Err(()) => {
                if let Some(name) = key_name
                    && let Some(entry) = self.by_name.get_mut(name)
                {
                    entry.inserted_at = now;
                    if let Some(id_entry) = self.by_id.get_mut(&entry.info.topic_id) {
                        id_entry.inserted_at = now;
                    }
                } else if let Some(id) = key_id
                    && let Some(entry) = self.by_id.get_mut(&id)
                {
                    entry.inserted_at = now;
                    if let Some(name_entry) = self.by_name.get_mut(&entry.info.name) {
                        name_entry.inserted_at = now;
                    }
                }
            }
        }
    }
}

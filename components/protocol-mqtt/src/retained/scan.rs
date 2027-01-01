//! Retained query planning and paginated scan stream.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use broker_core::errors::BrokerError;
use broker_core::routing::TopicFilter;
use bytes::{BufMut, Bytes, BytesMut};
use partition_client::{Cursor, Error as KvError, Query, Scan, TableId};

use super::store::RetainedStore;
use super::{
    MAX_STALE_CURSOR_CONSECUTIVE_RETRIES, MAX_STALE_CURSOR_TOTAL_RESTARTS, NS_NORMAL, NS_SYSTEM,
    ROW_CURRENT, ResolvedRetained,
};

/// Planned KV access strategy for an MQTT [`TopicFilter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FilterPlan {
    Exact {
        topic: String,
    },
    Scan {
        namespace: u16,
        /// Exact parent topic to check before prefix scanning (e.g. `a` for `a/#`).
        exact_parent: Option<String>,
        /// Literal topic prefix for `Scan::Prefix`.
        prefix: Bytes,
        /// Exclusive upper bound used when restarting a scan via `Scan::Range` after `StaleCursor`.
        upper_bound: Bytes,
    },
}

pub(super) fn plan_filter_query(filter: &TopicFilter) -> FilterPlan {
    if filter.is_exact() {
        return FilterPlan::Exact {
            topic: filter.as_str().to_string(),
        };
    }

    let raw = filter.as_str();
    let namespace = if raw.starts_with('$') {
        NS_SYSTEM
    } else {
        NS_NORMAL
    };
    let levels = filter.levels();
    let first_wild = levels
        .iter()
        .position(|l| l == "+" || l == "#")
        .unwrap_or(0);

    if first_wild == 0 {
        return FilterPlan::Scan {
            namespace,
            exact_parent: None,
            prefix: Bytes::new(),
            upper_bound: Bytes::from_static(&[0xFF]),
        };
    }

    let literal_head = levels[..first_wild].join("/");
    let exact_parent = if levels[first_wild] == "#" && !literal_head.is_empty() {
        Some(literal_head.clone())
    } else {
        None
    };
    let prefix_str = format!("{literal_head}/");
    let prefix = Bytes::from(prefix_str.into_bytes());
    let upper_bound = prefix_end_bytes(&prefix)
        .map(Bytes::from)
        .unwrap_or_else(|| Bytes::from_static(&[0xFF]));

    FilterPlan::Scan {
        namespace,
        exact_parent,
        prefix,
        upper_bound,
    }
}

/// Paginated async stream of live retained messages matching one MQTT [`TopicFilter`].
pub struct RetainedScanStream {
    store: Arc<RetainedStore>,
    filter: TopicFilter,
    read_time_ms: u64,
    state: ScanStreamState,
    prefetched: Option<Vec<ResolvedRetained>>,
}

struct ScanningState {
    namespace: u16,
    exact_parent: Option<String>,
    prefix: Bytes,
    upper_bound: Bytes,
    cursor: Option<Cursor>,
    last_seen: Option<Bytes>,
    started_prefix_scan: bool,
    consecutive_stale: usize,
    total_stale: usize,
}

enum ScanStreamState {
    ExactPending(String),
    Scanning(Box<ScanningState>),
    Done,
}

impl RetainedScanStream {
    pub(super) fn new(
        store: Arc<RetainedStore>,
        filter: TopicFilter,
        plan: FilterPlan,
        read_time_ms: u64,
    ) -> Self {
        let state = match plan {
            FilterPlan::Exact { topic } => ScanStreamState::ExactPending(topic),
            FilterPlan::Scan {
                namespace,
                exact_parent,
                prefix,
                upper_bound,
            } => ScanStreamState::Scanning(Box::new(ScanningState {
                namespace,
                exact_parent,
                prefix,
                upper_bound,
                cursor: None,
                last_seen: None,
                started_prefix_scan: false,
                consecutive_stale: 0,
                total_stale: 0,
            })),
        };
        Self {
            store,
            filter,
            read_time_ms,
            state,
            prefetched: None,
        }
    }

    pub(super) async fn prime_first_page(&mut self) -> Result<(), BrokerError> {
        let page = self.fetch_next_page_inner().await?;
        self.prefetched = page;
        Ok(())
    }

    /// Fast-path check for exact/empty `SUBSCRIBE` queries:
    /// - Returns `Some(None)` when the query is already complete with 0 matching items.
    /// - Returns `Some(Some(item))` when the query is already complete with exactly 1 item.
    /// - Returns `None` when multiple items or further KV pages remain (caller streams via worker).
    pub fn take_single_item_if_done(&mut self) -> Option<Option<ResolvedRetained>> {
        if !matches!(self.state, ScanStreamState::Done) {
            return None;
        }
        match &self.prefetched {
            None => Some(None),
            Some(items) if items.is_empty() => {
                self.prefetched = None;
                Some(None)
            }
            Some(items) if items.len() == 1 => {
                let item = self.prefetched.take().and_then(|mut v| v.pop());
                Some(item)
            }
            Some(_) => None,
        }
    }

    /// Fetch the next non-empty page of matching live retained messages, or `Ok(None)` when done.
    pub async fn next_page(&mut self) -> Result<Option<Vec<ResolvedRetained>>, BrokerError> {
        if let Some(page) = self.prefetched.take() {
            return Ok(Some(page));
        }
        self.fetch_next_page_inner().await
    }

    async fn fetch_next_page_inner(
        &mut self,
    ) -> Result<Option<Vec<ResolvedRetained>>, BrokerError> {
        loop {
            match &mut self.state {
                ScanStreamState::Done => return Ok(None),
                ScanStreamState::ExactPending(topic) => {
                    let topic = std::mem::take(topic);
                    self.state = ScanStreamState::Done;
                    if let Some(item) = self.store.get_at(&topic, self.read_time_ms).await? {
                        return Ok(Some(vec![item]));
                    }
                    return Ok(None);
                }
                ScanStreamState::Scanning(scan) => {
                    let ScanningState {
                        namespace,
                        exact_parent,
                        prefix,
                        upper_bound,
                        cursor,
                        last_seen,
                        started_prefix_scan,
                        consecutive_stale,
                        total_stale,
                    } = scan.as_mut();
                    if let Some(parent) = exact_parent.take()
                        && let Some(item) = self.store.get_at(&parent, self.read_time_ms).await?
                    {
                        return Ok(Some(vec![item]));
                    }

                    if *started_prefix_scan && cursor.is_none() && *consecutive_stale == 0 {
                        self.state = ScanStreamState::Done;
                        return Ok(None);
                    }

                    let Some(query) = build_scan_query(
                        self.store.config.table_id,
                        *namespace,
                        prefix,
                        upper_bound,
                        last_seen.as_ref(),
                        cursor.as_ref(),
                    ) else {
                        self.state = ScanStreamState::Done;
                        return Ok(None);
                    };

                    let kv = self.store.require_kv()?;
                    let limit = self.store.config.page_limit();
                    let page_started = Instant::now();
                    match kv.scan(query, limit, cursor.clone()).await {
                        Ok(page) => {
                            if let Some(ref m) = self.store.metrics {
                                if !*started_prefix_scan {
                                    m.mqtt_retained_scans_total.fetch_add(1, Ordering::Relaxed);
                                }
                                m.mqtt_retained_scan_pages_total
                                    .fetch_add(1, Ordering::Relaxed);
                                m.record_mqtt_retained_latency(3, page_started.elapsed());
                            }
                            *started_prefix_scan = true;
                            *consecutive_stale = 0;
                            let mut matched = Vec::new();
                            for (key, rec) in page.rows {
                                *last_seen = Some(key.partition.key.clone());
                                if key.row.as_ref() != ROW_CURRENT {
                                    continue;
                                }
                                let Ok(topic) = std::str::from_utf8(&key.partition.key) else {
                                    continue;
                                };
                                if !self.filter.matches(topic) {
                                    continue;
                                }
                                if let Some(item) = self
                                    .store
                                    .decode_live_record(topic, rec, self.read_time_ms)
                                    .await?
                                {
                                    matched.push(item);
                                }
                            }
                            *cursor = page.next;
                            if cursor.is_none() {
                                self.state = ScanStreamState::Done;
                            }
                            if !matched.is_empty() {
                                return Ok(Some(matched));
                            }
                            // Follow `next` even on an empty page (e.g. non-matching or expired
                            // rows in one range before advancing to the next intersecting range).
                        }
                        Err(KvError::StaleCursor { .. }) => {
                            if let Some(ref m) = self.store.metrics {
                                m.mqtt_retained_stale_cursor_restarts_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            *consecutive_stale += 1;
                            *total_stale += 1;
                            if *consecutive_stale > MAX_STALE_CURSOR_CONSECUTIVE_RETRIES
                                || *total_stale > MAX_STALE_CURSOR_TOTAL_RESTARTS
                            {
                                self.state = ScanStreamState::Done;
                                return Err(BrokerError::from(KvError::StaleCursor {
                                    location: snafu::GenerateImplicitData::generate(),
                                }));
                            }
                            *cursor = None;
                            tokio::time::sleep(Duration::from_millis(
                                (*consecutive_stale as u64).min(5) * 10,
                            ))
                            .await;
                        }
                        Err(e) => {
                            self.state = ScanStreamState::Done;
                            return Err(e.into());
                        }
                    }
                }
            }
        }
    }
}

pub(super) fn build_scan_query(
    table: TableId,
    namespace: u16,
    prefix: &Bytes,
    upper_bound: &Bytes,
    last_seen: Option<&Bytes>,
    cursor: Option<&Cursor>,
) -> Option<Query> {
    // A cursor is tied to the exact query that produced it. Only change the lower bound
    // after StaleCursor, not at every page boundary (including guard-only pages).
    match cursor {
        Some(Cursor::Local(c)) => return Some(c.query.clone()),
        Some(Cursor::Routed { query, .. }) => return Some(query.clone()),
        None => {}
    }
    match last_seen {
        None => Some(Query {
            table,
            scan: Scan::Prefix {
                namespace,
                prefix: prefix.clone(),
            },
        }),
        Some(prev) => {
            let mut next_start = BytesMut::with_capacity(prev.len() + 1);
            next_start.extend_from_slice(prev);
            next_start.put_u8(0);
            let start = next_start.freeze();
            if start >= *upper_bound {
                return None;
            }
            Some(Query {
                table,
                scan: Scan::Range {
                    namespace,
                    start,
                    end: upper_bound.clone(),
                },
            })
        }
    }
}

/// Compute the exclusive upper bound for a binary prefix scan (lexicographic `+1`).
fn prefix_end_bytes(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

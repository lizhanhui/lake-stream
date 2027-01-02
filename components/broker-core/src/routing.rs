use std::collections::HashSet;
use std::time::Duration;

use quanta::Instant;

use parking_lot::RwLock;
use partition_client::BrokerClientError;
use partition_client::broker::{
    BindingChange, BindingDestinationType, BrokerError as PmBrokerError, BrokerMutation,
    BrokerQuery, BrokerResult, TopicLookupKey,
};
use uuid::Uuid;

use crate::errors::{BrokerError, InvalidConfigSnafu, InvalidTopicSnafu, MetadataSnafu};
use crate::metadata::BrokerMetadataStore;

const BINDING_CACHE_TTL: Duration = Duration::from_secs(2);
/// Maximum time a warm-cache `ensure_fresh` check may wait on PM before serving the cached
/// bindings stale-while-PM-unavailable (prevents 10s publish stalls during PM outages/restarts).
const BINDING_SWR_REFRESH_TIMEOUT: Duration = Duration::from_millis(250);

/// Partition key & routing strategy for MQTT messages forwarded into a Kafka topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum MqttPartitionStrategy {
    /// Default: `Record.key = concrete MQTT topic`, `partition = murmur2(topic) % num_partitions`.
    #[default]
    Topic = 0,
    /// `Record.key = publisher ClientID` (falling back to topic), `partition = murmur2(key) % num_partitions`.
    ClientId = 1,
    /// `Record.key = concrete MQTT topic`, `partition = atomic_rr % num_partitions`.
    RoundRobin = 2,
}

impl MqttPartitionStrategy {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Topic),
            1 => Some(Self::ClientId),
            2 => Some(Self::RoundRobin),
            _ => None,
        }
    }

    pub fn from_config_str(s: &str) -> Result<Self, BrokerError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "" | "topic" => Ok(Self::Topic),
            "client_id" | "clientid" => Ok(Self::ClientId),
            "round_robin" | "roundrobin" => Ok(Self::RoundRobin),
            other => InvalidConfigSnafu {
                message: format!(
                    "invalid mqtt.partition.key '{other}' (expected 'topic', 'client_id', or 'round_robin')"
                ),
            }
            .fail(),
        }
    }

    pub fn as_config_str(self) -> &'static str {
        match self {
            Self::Topic => "topic",
            Self::ClientId => "client_id",
            Self::RoundRobin => "round_robin",
        }
    }
}

/// Destination category bound to a hierarchical topic filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum DestinationType {
    /// Durable partitioned log (Kafka topics, stream subscriptions).
    Stream = 1,
    /// Future point-to-point queue (AMQP 0-9-1 / NATS queue groups).
    Queue = 2,
    /// Ephemeral pub/sub subscription (MQTT / Core NATS).
    Subscription = 3,
}

impl DestinationType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Stream),
            2 => Some(Self::Queue),
            3 => Some(Self::Subscription),
            _ => None,
        }
    }
}

/// Hierarchical `/` topic filter supporting `+` (single-level) and `#` (multi-level tail) wildcards,
/// enforcing `[MQTT-4.7.2-1]` `$`-prefix namespace isolation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicFilter {
    raw: String,
    levels: Vec<String>,
}

impl TopicFilter {
    pub fn parse(filter: &str) -> Result<Self, BrokerError> {
        if filter.is_empty() || filter.contains('\0') {
            return InvalidTopicSnafu {
                message: "topic filter cannot be empty or contain NUL",
            }
            .fail();
        }
        let levels: Vec<String> = filter.split('/').map(str::to_string).collect();
        for (idx, level) in levels.iter().enumerate() {
            if level.contains('#') && (level != "#" || idx + 1 != levels.len()) {
                return InvalidTopicSnafu {
                    message: format!("invalid '#' wildcard placement in filter '{filter}'"),
                }
                .fail();
            }
            if level.contains('+') && level != "+" {
                return InvalidTopicSnafu {
                    message: format!("invalid '+' wildcard placement in filter '{filter}'"),
                }
                .fail();
            }
        }
        Ok(Self {
            raw: filter.to_string(),
            levels,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    pub fn levels(&self) -> &[String] {
        &self.levels
    }

    pub fn is_exact(&self) -> bool {
        !self.levels.iter().any(|l| l == "+" || l == "#")
    }

    /// Match a concrete hierarchical topic name (`/`-separated) against this filter,
    /// enforcing `[MQTT-4.7.2-1]` so leading `+` or `#` never match `$`-prefixed topics.
    pub fn matches(&self, topic: &str) -> bool {
        if topic.is_empty() {
            return false;
        }
        if topic.starts_with('$')
            && self
                .levels
                .first()
                .is_some_and(|first| first == "+" || first == "#")
        {
            return false;
        }
        let topic_levels: Vec<&str> = topic.split('/').collect();
        let mut fi = 0usize;
        let mut ti = 0usize;

        while fi < self.levels.len() {
            let f = self.levels[fi].as_str();
            if f == "#" {
                return true;
            }
            if ti >= topic_levels.len() {
                return false;
            }
            if f != "+" && f != topic_levels[ti] {
                return false;
            }
            fi += 1;
            ti += 1;
        }

        ti == topic_levels.len()
    }

    /// Returns `true` if `self` and `other` can potentially match a common concrete topic.
    pub fn overlaps(&self, other: &TopicFilter) -> bool {
        let self_dollar = self.raw.starts_with('$');
        let other_dollar = other.raw.starts_with('$');
        if self_dollar != other_dollar {
            return false;
        }
        let mut i = 0usize;
        loop {
            let a = self.levels.get(i).map(String::as_str);
            let b = other.levels.get(i).map(String::as_str);
            match (a, b) {
                (Some("#"), _) | (_, Some("#")) => return true,
                (None, None) => return true,
                (Some(_), None) | (None, Some(_)) => return false,
                (Some("+"), Some(_)) | (Some(_), Some("+")) => {
                    i += 1;
                }
                (Some(la), Some(lb)) if la == lb => {
                    i += 1;
                }
                _ => return false,
            }
        }
    }
}

/// Validate a concrete MQTT publish topic (must be non-empty, no `+`, `#`, or NUL).
pub fn validate_concrete_topic(topic: &str) -> Result<(), BrokerError> {
    if topic.is_empty() || topic.contains('\0') {
        return InvalidTopicSnafu {
            message: "publish topic cannot be empty or contain NUL",
        }
        .fail();
    }
    if topic.contains('+') || topic.contains('#') {
        return InvalidTopicSnafu {
            message: format!("publish topic '{topic}' cannot contain wildcards"),
        }
        .fail();
    }
    Ok(())
}

/// Validate one MQTT filter for a Kafka stream exchange binding, rejecting `$share/...` filters
/// and malformed wildcards with `BrokerError::InvalidConfig`.
pub fn parse_exchange_filter(filter: &str) -> Result<TopicFilter, BrokerError> {
    let trimmed = filter.trim();
    if trimmed.starts_with("$share/") || trimmed == "$share" {
        return InvalidConfigSnafu {
            message: format!(
                "shared subscription filter '{trimmed}' cannot be bound to a Kafka stream"
            ),
        }
        .fail();
    }
    if trimmed.len() > 512 {
        return InvalidConfigSnafu {
            message: format!("mqtt binding filter exceeds 512 bytes: '{trimmed}'"),
        }
        .fail();
    }
    TopicFilter::parse(trimmed).map_err(|e| {
        InvalidConfigSnafu {
            message: format!("invalid mqtt binding filter '{trimmed}': {e}"),
        }
        .build()
    })
}

/// Parse a comma-separated `mqtt.bindings` configuration value into deduplicated, validated
/// MQTT topic filter strings (supports empty string to clear all exchange bindings).
pub fn parse_mqtt_bindings_csv(raw: &str) -> Result<Vec<String>, BrokerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for part in trimmed.split(',') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let parsed = parse_exchange_filter(p)?;
        let s = parsed.as_str().to_string();
        if seen.insert(s.clone()) {
            out.push(s);
        }
    }
    Ok(out)
}

/// Format exchange filters into a deterministic comma-separated `mqtt.bindings` value.
pub fn format_mqtt_bindings_csv(filters: &[String]) -> String {
    let mut sorted = filters.to_vec();
    sorted.sort();
    sorted.dedup();
    sorted.join(",")
}

/// Parse an MQTT 5.0 shared subscription filter of the form `$share/{ShareName}/{filter}`.
pub fn parse_shared_subscription(filter: &str) -> Result<Option<(&str, &str)>, BrokerError> {
    let Some(rest) = filter.strip_prefix("$share/") else {
        return Ok(None);
    };
    let Some((group, inner)) = rest.split_once('/') else {
        return InvalidTopicSnafu {
            message: format!("malformed shared subscription '{filter}': missing inner filter"),
        }
        .fail();
    };
    if group.is_empty() || group.contains('+') || group.contains('#') || group.contains('\0') {
        return InvalidTopicSnafu {
            message: format!("invalid shared subscription group name in '{filter}'"),
        }
        .fail();
    }
    TopicFilter::parse(inner)?;
    Ok(Some((group, inner)))
}

/// Normalize a Kafka topic name (`orders.created`) into a default hierarchical
/// internal routing filter (`orders/created`) for cross-protocol bindings.
pub fn kafka_topic_to_routing_filter(topic_name: &str) -> String {
    if topic_name.contains('/') {
        topic_name.to_string()
    } else {
        topic_name.replace('.', "/")
    }
}

/// Deterministic Kafka-compatible Murmur2 partition assignment for an MQTT key routed to a
/// multi-partition Kafka stream.
pub fn murmur2_topic_partition(key: &[u8], num_partitions: i32) -> i32 {
    if num_partitions <= 1 {
        return 0;
    }
    let hash = kafka_murmur2(key) & 0x7FFF_FFFF;
    (hash % (num_partitions as u32)) as i32
}

fn kafka_murmur2(data: &[u8]) -> u32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;

    let len = data.len();
    let mut h: u32 = SEED ^ (len as u32);
    let chunks = len / 4;
    for i in 0..chunks {
        let idx = i * 4;
        let mut k = u32::from_le_bytes([data[idx], data[idx + 1], data[idx + 2], data[idx + 3]]);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    let rem = len % 4;
    let tail = chunks * 4;
    if rem == 3 {
        h ^= (data[tail + 2] as u32) << 16;
    }
    if rem >= 2 {
        h ^= (data[tail + 1] as u32) << 8;
    }
    if rem >= 1 {
        h ^= data[tail] as u32;
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^ (h >> 15)
}

/// Binding connecting a topic filter to a destination resource (`Stream`, `Queue`, `Subscription`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Binding {
    pub binding_id: u64,
    pub filter: TopicFilter,
    pub destination_type: DestinationType,
    pub destination_id: Uuid,
    /// `true` for the automatic 1:1 default binding (`home/room/23 -> home.room.23`);
    /// `false` for user-managed exchange bindings (`mqtt.bindings`).
    pub is_default: bool,
}

#[derive(Default)]
struct BindingCache {
    bindings: Vec<Binding>,
    loaded_at: Option<Instant>,
}

/// Protocol-independent routing table backed by `broker_binding` in MySQL with TTL + mesh sync.
pub struct BindingStore {
    store: BrokerMetadataStore,
    cache: RwLock<BindingCache>,
}

impl BindingStore {
    pub fn new(store: BrokerMetadataStore) -> Self {
        Self {
            store,
            cache: RwLock::new(BindingCache::default()),
        }
    }

    /// Reload bindings from PM if the local cache has exceeded `BINDING_CACHE_TTL` (2s).
    ///
    /// Once populated, refresh waits at most `BINDING_SWR_REFRESH_TIMEOUT` so a transient PM
    /// outage never stalls warm-route MQTT publishes for the full RPC retry budget.
    pub async fn ensure_fresh(&self) {
        let (has_cache, needs_reload) = {
            let guard = self.cache.read();
            match guard.loaded_at {
                None => (false, true),
                Some(t) => (true, t.elapsed() >= BINDING_CACHE_TTL),
            }
        };
        if !needs_reload {
            return;
        }
        if !has_cache {
            let _ = self.reload().await;
            return;
        }
        let refreshed = tokio::time::timeout(BINDING_SWR_REFRESH_TIMEOUT, self.reload()).await;
        if !matches!(refreshed, Ok(Ok(()))) {
            // Back off next refresh attempt for `BINDING_CACHE_TTL` while serving cached bindings.
            self.cache.write().loaded_at = Some(Instant::now());
        }
    }

    pub async fn reload(&self) -> Result<(), BrokerError> {
        let loaded = self.fetch_bindings_from_pm(None).await?;
        let mut guard = self.cache.write();
        guard.bindings = loaded;
        guard.loaded_at = Some(Instant::now());
        Ok(())
    }

    async fn fetch_bindings_from_pm(
        &self,
        topic_id: Option<Uuid>,
    ) -> Result<Vec<Binding>, BrokerError> {
        for _ in 0..4 {
            let mut loaded = Vec::new();
            let mut cursor = None;
            let mut stale = false;
            loop {
                match self
                    .store
                    .client()
                    .query(BrokerQuery::ListBindings { topic_id, cursor }, None)
                    .await
                {
                    Ok(BrokerResult::Bindings(page)) => {
                        for b in page.bindings {
                            let Ok(filter) = TopicFilter::parse(&b.topic_filter) else {
                                continue;
                            };
                            let destination_type = match b.destination_type {
                                BindingDestinationType::Stream => DestinationType::Stream,
                                BindingDestinationType::Queue => DestinationType::Queue,
                                BindingDestinationType::Subscription => {
                                    DestinationType::Subscription
                                }
                            };
                            loaded.push(Binding {
                                binding_id: b.binding_id,
                                filter,
                                destination_type,
                                destination_id: b.destination_id,
                                is_default: b.is_default,
                            });
                        }
                        cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                    Err(BrokerClientError::Broker(PmBrokerError::StaleCursor)) => {
                        stale = true;
                        break;
                    }
                    Err(e) => return Err(e.into()),
                    Ok(other) => {
                        return MetadataSnafu {
                            message: format!("unexpected ListBindings reply: {other:?}"),
                        }
                        .fail();
                    }
                }
            }
            if !stale {
                return Ok(loaded);
            }
        }
        MetadataSnafu {
            message: "ListBindings repeatedly hit StaleCursor under churn",
        }
        .fail()
    }

    async fn apply_topic_binding_change(
        &self,
        topic_id: Uuid,
        change: BindingChange,
    ) -> Result<(), BrokerError> {
        for _ in 0..4 {
            let expected_version = match self
                .store
                .query(BrokerQuery::GetTopic {
                    key: TopicLookupKey::Id(topic_id),
                })
                .await?
            {
                BrokerResult::TopicLookup(tl) => match tl.topic {
                    Some(t) => t.bindings_version,
                    None => {
                        return crate::errors::UnknownTopicIdSnafu { topic_id }.fail();
                    }
                },
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected GetTopic reply: {other:?}"),
                    }
                    .fail();
                }
            };
            let peer = self.store.local_peer()?;
            match self
                .store
                .client()
                .mutate(
                    partition_client::broker::BrokerCaller::Registered(peer),
                    BrokerMutation::ChangeBindings {
                        topic_id,
                        expected_bindings_version: expected_version,
                        change: change.clone(),
                    },
                    None,
                )
                .await
            {
                Ok((BrokerResult::ChangeBindings(_), _)) => {
                    let _ = self.reload().await;
                    return Ok(());
                }
                Err(BrokerClientError::Broker(PmBrokerError::Conflict { .. })) => continue,
                Err(e) => return Err(e.into()),
                Ok(other) => {
                    return MetadataSnafu {
                        message: format!("unexpected ChangeBindings reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
        MetadataSnafu {
            message: "ChangeBindings conflicted repeatedly",
        }
        .fail()
    }

    pub async fn add_binding(
        &self,
        topic_filter: &str,
        destination_type: DestinationType,
        destination_id: Uuid,
    ) -> Result<(), BrokerError> {
        let parsed = if destination_type == DestinationType::Stream {
            parse_exchange_filter(topic_filter)?
        } else {
            TopicFilter::parse(topic_filter)?
        };
        self.apply_topic_binding_change(
            destination_id,
            BindingChange::Add(vec![parsed.as_str().to_owned()]),
        )
        .await
    }

    /// Fetch all bindings for a Kafka stream topic directly from PM (fresh admin view).
    pub async fn list_topic_bindings(&self, topic_id: Uuid) -> Result<Vec<Binding>, BrokerError> {
        let mut out = self.fetch_bindings_from_pm(Some(topic_id)).await?;
        out.sort_by(|a, b| {
            b.is_default
                .cmp(&a.is_default)
                .then_with(|| a.filter.as_str().cmp(b.filter.as_str()))
        });
        Ok(out)
    }

    /// Return the sorted list of user-configured (`is_default = 0`) exchange filters for `topic_id`.
    pub async fn list_exchange_filters(&self, topic_id: Uuid) -> Result<Vec<String>, BrokerError> {
        let all = self.list_topic_bindings(topic_id).await?;
        let mut filters: Vec<String> = all
            .into_iter()
            .filter(|b| !b.is_default)
            .map(|b| b.filter.as_str().to_string())
            .collect();
        filters.sort();
        Ok(filters)
    }

    /// Atomically replace all non-default (`is_default = 0`) exchange bindings for `topic_id`.
    pub async fn set_exchange_bindings(
        &self,
        topic_id: Uuid,
        filters: &[String],
    ) -> Result<(), BrokerError> {
        let validated: Vec<String> = filters
            .iter()
            .map(|f| parse_exchange_filter(f).map(|tf| tf.as_str().to_owned()))
            .collect::<Result<_, _>>()?;
        self.apply_topic_binding_change(topic_id, BindingChange::Set(validated))
            .await
    }

    /// Idempotently append one or more exchange filters (`is_default = 0`) to `topic_id`.
    pub async fn append_exchange_bindings(
        &self,
        topic_id: Uuid,
        filters: &[String],
    ) -> Result<(), BrokerError> {
        let validated: Vec<String> = filters
            .iter()
            .map(|f| parse_exchange_filter(f).map(|tf| tf.as_str().to_owned()))
            .collect::<Result<_, _>>()?;
        if validated.is_empty() {
            return Ok(());
        }
        self.apply_topic_binding_change(topic_id, BindingChange::Add(validated))
            .await
    }

    /// Remove the specified non-default (`is_default = 0`) exchange filters from `topic_id`.
    pub async fn subtract_exchange_bindings(
        &self,
        topic_id: Uuid,
        filters: &[String],
    ) -> Result<(), BrokerError> {
        let validated: Vec<String> = filters
            .iter()
            .map(|f| parse_exchange_filter(f).map(|tf| tf.as_str().to_owned()))
            .collect::<Result<_, _>>()?;
        if validated.is_empty() {
            return Ok(());
        }
        self.apply_topic_binding_change(topic_id, BindingChange::Subtract(validated))
            .await
    }

    /// Clear all non-default (`is_default = 0`) exchange bindings for `topic_id`.
    pub async fn clear_exchange_bindings(&self, topic_id: Uuid) -> Result<(), BrokerError> {
        self.apply_topic_binding_change(topic_id, BindingChange::Clear)
            .await
    }

    /// Resolve all destinations whose bound filter matches `routing_topic`.
    pub fn match_destinations(&self, routing_topic: &str) -> Vec<(DestinationType, Uuid)> {
        let guard = self.cache.read();
        guard
            .bindings
            .iter()
            .filter(|b| b.filter.matches(routing_topic))
            .map(|b| (b.destination_type, b.destination_id))
            .collect()
    }

    /// Resolve all `Stream` bindings matching concrete `routing_topic`, **deduplicated per
    /// `topic_id`** (at most one entry per target Kafka topic even when multiple overlapping
    /// filters on that topic match), returning `(topic_id, is_exact_1to1_default)`.
    pub fn match_stream_bindings(&self, routing_topic: &str) -> Vec<(Uuid, bool)> {
        let guard = self.cache.read();
        let mut out: Vec<(Uuid, bool)> = Vec::new();
        for b in &guard.bindings {
            if b.destination_type != DestinationType::Stream || !b.filter.matches(routing_topic) {
                continue;
            }
            let is_1to1 = b.is_default && b.filter.as_str() == routing_topic;
            if let Some(slot) = out.iter_mut().find(|(tid, _)| *tid == b.destination_id) {
                slot.1 |= is_1to1;
            } else {
                out.push((b.destination_id, is_1to1));
            }
        }
        out
    }

    /// Return all `Stream` destination UUIDs whose binding filter overlaps a subscription `filter`.
    pub fn overlapping_streams(&self, filter: &TopicFilter) -> Vec<Uuid> {
        let guard = self.cache.read();
        let mut out = Vec::new();
        for b in &guard.bindings {
            if b.destination_type == DestinationType::Stream
                && b.filter.overlaps(filter)
                && !out.contains(&b.destination_id)
            {
                out.push(b.destination_id);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_filter_matching_and_dollar_isolation() {
        let exact = TopicFilter::parse("orders/us/created").unwrap();
        assert!(exact.matches("orders/us/created"));
        assert!(!exact.matches("orders/eu/created"));
        assert!(!exact.matches("orders/us"));

        let plus = TopicFilter::parse("sensors/+/temperature").unwrap();
        assert!(plus.matches("sensors/room-1/temperature"));
        assert!(!plus.matches("sensors/room-1/humidity"));
        assert!(!plus.matches("sensors/a/b/temperature"));

        let hash = TopicFilter::parse("sensors/#").unwrap();
        assert!(hash.matches("sensors/room-1/temperature"));
        assert!(hash.matches("sensors/room-1"));
        assert!(hash.matches("sensors"));
        assert!(!hash.matches("orders/created"));

        let root_hash = TopicFilter::parse("#").unwrap();
        assert!(root_hash.matches("anything/at/all"));
        assert!(!root_hash.matches("$SYS/broker/clients"));
        let root_plus = TopicFilter::parse("+/broker/clients").unwrap();
        assert!(!root_plus.matches("$SYS/broker/clients"));
        let sys_hash = TopicFilter::parse("$SYS/#").unwrap();
        assert!(sys_hash.matches("$SYS/broker/clients"));
        assert!(!sys_hash.matches("sensors/temp"));

        assert!(TopicFilter::parse("sensors/#/temp").is_err());
        assert!(TopicFilter::parse("sensors/a+b/temp").is_err());
        assert!(TopicFilter::parse("").is_err());
    }

    #[test]
    fn exchange_binding_csv_validation_and_strategy_parsing() {
        assert_eq!(
            parse_mqtt_bindings_csv("home/+/temp, garage/#, home/+/temp").unwrap(),
            vec!["home/+/temp".to_string(), "garage/#".to_string()]
        );
        assert!(parse_mqtt_bindings_csv("").unwrap().is_empty());
        assert!(parse_mqtt_bindings_csv("$share/g/home/#").is_err());
        assert!(parse_mqtt_bindings_csv("home/#/bad").is_err());
        assert_eq!(
            format_mqtt_bindings_csv(&["z/#".into(), "a/+".into(), "z/#".into()]),
            "a/+,z/#"
        );

        assert_eq!(
            MqttPartitionStrategy::from_config_str("topic").unwrap(),
            MqttPartitionStrategy::Topic
        );
        assert_eq!(
            MqttPartitionStrategy::from_config_str("client_id").unwrap(),
            MqttPartitionStrategy::ClientId
        );
        assert_eq!(
            MqttPartitionStrategy::from_config_str("round_robin").unwrap(),
            MqttPartitionStrategy::RoundRobin
        );
        assert!(MqttPartitionStrategy::from_config_str("unknown").is_err());
    }

    #[test]
    fn shared_subscription_parsing() {
        assert_eq!(parse_shared_subscription("sensors/#").unwrap(), None);
        assert_eq!(
            parse_shared_subscription("$share/workers/sensors/+/temp").unwrap(),
            Some(("workers", "sensors/+/temp"))
        );
        assert!(parse_shared_subscription("$share/").is_err());
        assert!(parse_shared_subscription("$share/workers/").is_err());
        assert!(parse_shared_subscription("$share/w+1/a/b").is_err());
        assert!(parse_shared_subscription("$share//a/b").is_err());
    }

    #[test]
    fn topic_filter_overlap_checks() {
        let a = TopicFilter::parse("devices/+/cmd").unwrap();
        let b = TopicFilter::parse("devices/v42/cmd").unwrap();
        let c = TopicFilter::parse("sensors/#").unwrap();
        let d = TopicFilter::parse("$SYS/#").unwrap();
        let all = TopicFilter::parse("#").unwrap();

        assert!(a.overlaps(&b));
        assert!(b.overlaps(&a));
        assert!(!a.overlaps(&c));
        assert!(!all.overlaps(&d));
        assert!(d.overlaps(&TopicFilter::parse("$SYS/+/uptime").unwrap()));
    }

    #[test]
    fn kafka_topic_normalization_and_partitioning() {
        assert_eq!(
            kafka_topic_to_routing_filter("orders.created"),
            "orders/created"
        );
        assert_eq!(
            kafka_topic_to_routing_filter("sensors/temp"),
            "sensors/temp"
        );
        let p = murmur2_topic_partition(b"sensors/dev-42/temp", 12);
        assert!((0..12).contains(&p));
        assert_eq!(p, murmur2_topic_partition(b"sensors/dev-42/temp", 12));
    }
}

use parking_lot::RwLock;
use snafu::ResultExt;
use sqlx::Row;
use uuid::Uuid;

use crate::errors::{BrokerError, DatabaseSnafu, InvalidTopicSnafu};
use crate::metadata::BrokerMetadataStore;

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

    /// Returns `true` if this filter contains no `+` or `#` wildcards.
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

/// Deterministic Kafka-compatible Murmur2 partition assignment for an MQTT topic routed to a
/// multi-partition Kafka stream, keeping all messages for the same concrete topic ordered on one
/// partition (`[MQTT-4.6.0-6]`).
pub fn murmur2_topic_partition(topic: &[u8], num_partitions: i32) -> i32 {
    if num_partitions <= 1 {
        return 0;
    }
    let hash = kafka_murmur2(topic) & 0x7FFF_FFFF;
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
}

/// Protocol-independent routing table backed by `broker_binding` in MySQL.
pub struct BindingStore {
    store: BrokerMetadataStore,
    cache: RwLock<Vec<Binding>>,
}

impl BindingStore {
    pub fn new(store: BrokerMetadataStore) -> Self {
        Self {
            store,
            cache: RwLock::new(Vec::new()),
        }
    }

    pub async fn reload(&self) -> Result<(), BrokerError> {
        let rows = sqlx::query(
            "SELECT binding_id, topic_filter, destination_type, destination_id FROM broker_binding",
        )
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "load broker_binding rows",
        })?;

        let mut loaded = Vec::with_capacity(rows.len());
        for row in rows {
            let binding_id: u64 = row.get("binding_id");
            let filter_str: String = row.get("topic_filter");
            let dest_type_raw: u8 = row.get("destination_type");
            let dest_bytes: Vec<u8> = row.get("destination_id");
            let Ok(filter) = TopicFilter::parse(&filter_str) else {
                continue;
            };
            let Some(destination_type) = DestinationType::from_u8(dest_type_raw) else {
                continue;
            };
            let Ok(destination_id) = Uuid::from_slice(&dest_bytes) else {
                continue;
            };
            loaded.push(Binding {
                binding_id,
                filter,
                destination_type,
                destination_id,
            });
        }
        *self.cache.write() = loaded;
        Ok(())
    }

    pub async fn add_binding(
        &self,
        topic_filter: &str,
        destination_type: DestinationType,
        destination_id: Uuid,
    ) -> Result<(), BrokerError> {
        let parsed = TopicFilter::parse(topic_filter)?;
        sqlx::query(
            "INSERT IGNORE INTO broker_binding (topic_filter, destination_type, destination_id)
             VALUES (?, ?, ?)",
        )
        .bind(parsed.as_str())
        .bind(destination_type as u8)
        .bind(destination_id.as_bytes().as_slice())
        .execute(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "insert broker_binding",
        })?;
        let _ = self.reload().await;
        Ok(())
    }

    /// Resolve all destinations whose bound filter matches `routing_topic`.
    pub fn match_destinations(&self, routing_topic: &str) -> Vec<(DestinationType, Uuid)> {
        let guard = self.cache.read();
        guard
            .iter()
            .filter(|b| b.filter.matches(routing_topic))
            .map(|b| (b.destination_type, b.destination_id))
            .collect()
    }

    /// Resolve all `Stream` bindings matching concrete `routing_topic`, returning
    /// `(topic_id, is_exact_1to1)`.
    pub fn match_stream_bindings(&self, routing_topic: &str) -> Vec<(Uuid, bool)> {
        let guard = self.cache.read();
        guard
            .iter()
            .filter(|b| {
                b.destination_type == DestinationType::Stream && b.filter.matches(routing_topic)
            })
            .map(|b| (b.destination_id, b.filter.as_str() == routing_topic))
            .collect()
    }

    /// Return all `Stream` destination UUIDs whose binding filter overlaps a subscription `filter`.
    pub fn overlapping_streams(&self, filter: &TopicFilter) -> Vec<Uuid> {
        let guard = self.cache.read();
        let mut out = Vec::new();
        for b in guard.iter() {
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

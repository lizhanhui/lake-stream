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
    /// Future ephemeral pub/sub subscription (MQTT / Core NATS).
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

/// Hierarchical `/` topic filter supporting `+` (single-level) and `#` (multi-level tail) wildcards.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicFilter {
    raw: String,
    levels: Vec<String>,
}

impl TopicFilter {
    pub fn parse(filter: &str) -> Result<Self, BrokerError> {
        if filter.is_empty() {
            return InvalidTopicSnafu {
                message: "topic filter cannot be empty",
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

    /// Match a concrete hierarchical topic name (`/`-separated) against this filter.
    pub fn matches(&self, topic: &str) -> bool {
        if topic.is_empty() {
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_filter_matching() {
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

        assert!(TopicFilter::parse("sensors/#/temp").is_err());
        assert!(TopicFilter::parse("sensors/a+b/temp").is_err());
        assert!(TopicFilter::parse("").is_err());
    }

    #[test]
    fn kafka_topic_normalization() {
        assert_eq!(
            kafka_topic_to_routing_filter("orders.created"),
            "orders/created"
        );
        assert_eq!(
            kafka_topic_to_routing_filter("sensors/temp"),
            "sensors/temp"
        );
    }
}

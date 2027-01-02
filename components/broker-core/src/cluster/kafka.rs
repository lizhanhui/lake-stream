use uuid::Uuid;

use super::BrokerNodeInfo;

pub use partition_client::broker::algo::rendezvous_score;

/// Kafka discovery and affinity over one live membership snapshot.
pub struct KafkaBrokers<'a> {
    live: &'a [BrokerNodeInfo],
}

impl<'a> KafkaBrokers<'a> {
    pub fn new(live: &'a [BrokerNodeInfo]) -> Self {
        Self { live }
    }

    pub fn iter(&self) -> impl Iterator<Item = &'a BrokerNodeInfo> {
        self.live.iter().filter(|node| node.kafka_port != 0)
    }

    /// Deterministic rendezvous-hash soft-affinity owner for `(topic_id, partition)`.
    pub fn owner_for_partition(
        &self,
        topic_id: Uuid,
        partition: i32,
    ) -> Option<&'a BrokerNodeInfo> {
        let mut key = [0u8; 20];
        key[..16].copy_from_slice(topic_id.as_bytes());
        key[16..20].copy_from_slice(&partition.to_be_bytes());
        self.rendezvous_pick(&key)
    }

    /// Deterministic rendezvous-hash soft-affinity coordinator for `group_id`.
    pub fn owner_for_group(&self, group_id: &str) -> Option<&'a BrokerNodeInfo> {
        self.rendezvous_pick(group_id.as_bytes())
    }

    fn rendezvous_pick(&self, key: &[u8]) -> Option<&'a BrokerNodeInfo> {
        self.iter()
            .max_by_key(|node| (rendezvous_score(key, node.broker_id), node.broker_id))
    }
}

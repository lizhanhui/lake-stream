use uuid::Uuid;

use super::BrokerNodeInfo;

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

/// Deterministic 64-bit HRW score combining `key` and `broker_id` (FNV-1a + SplitMix64 finalizer).
#[inline]
pub fn rendezvous_score(key: &[u8], broker_id: i32) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for b in broker_id.to_be_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^ (h >> 31)
}

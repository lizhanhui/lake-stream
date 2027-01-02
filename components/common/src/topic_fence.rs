//! Topic provisioning create-fence types shared across `rpc`, `client`, and `stream-manager`.
//!
//! Pure POD/algorithm types with zero storage or database dependencies.

use serde::{Deserialize, Serialize};

use crate::types::{ExtentPolicy, StorageClass, TimestampType};

/// Reserved stream-name prefix for broker topic partitions (`t/{topic_id}/p/{p}`).
pub const TOPIC_STREAM_PREFIX: &str = "t/";

/// Returns `true` if `stream_name` lies in the reserved broker topic stream namespace.
#[inline]
pub fn is_topic_stream_name(stream_name: &str) -> bool {
    stream_name.starts_with(TOPIC_STREAM_PREFIX)
}

/// Durable SM create-fence token allocated by PM per `BeginTopic`: `(namespace_id, provision_seq)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TopicCreateToken {
    pub namespace_id: [u8; 16],
    pub provision_seq: u64,
}

/// Immutable stream metadata returned by SM's extended `DescribeStreamResp` so callers can
/// verify identity, provisioning token, and spec before adopting an existing or `Pending` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamDescribeSpec {
    pub replication_factor: u8,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub policy: ExtentPolicy,
    pub topic_token: Option<TopicCreateToken>,
}

/// Compact durable set of closed `provision_seq` values for one PM `namespace_id`:
/// a contiguous closed prefix `[1..=closed_prefix]` plus merged disjoint inclusive intervals
/// `(start, end)` strictly above `closed_prefix + 1`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosedSeqSet {
    pub closed_prefix: u64,
    pub intervals: Vec<(u64, u64)>,
}

impl ClosedSeqSet {
    /// Returns `true` iff `seq` (`>= 1`) has been closed.
    pub fn contains(&self, seq: u64) -> bool {
        if seq == 0 {
            return false;
        }
        if seq <= self.closed_prefix {
            return true;
        }
        self.intervals
            .binary_search_by(|&(lo, hi)| {
                if seq < lo {
                    std::cmp::Ordering::Greater
                } else if seq > hi {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .is_ok()
    }

    /// Idempotently close `seq` (`>= 1`), merging adjacent intervals and advancing `closed_prefix`
    /// without ever closing an open gap. Returns `true` if `seq` was newly added.
    pub fn insert(&mut self, seq: u64) -> bool {
        if seq == 0 || self.contains(seq) {
            return false;
        }
        if seq == self.closed_prefix.saturating_add(1) {
            self.closed_prefix = seq;
            self.compact_prefix();
            return true;
        }
        let pos = self.intervals.partition_point(|&(lo, _)| lo < seq);
        let merge_prev = pos > 0 && self.intervals[pos - 1].1.saturating_add(1) == seq;
        let merge_next =
            pos < self.intervals.len() && seq.saturating_add(1) == self.intervals[pos].0;
        match (merge_prev, merge_next) {
            (true, true) => {
                let next_hi = self.intervals.remove(pos).1;
                self.intervals[pos - 1].1 = next_hi;
            }
            (true, false) => {
                self.intervals[pos - 1].1 = seq;
            }
            (false, true) => {
                self.intervals[pos].0 = seq;
            }
            (false, false) => {
                self.intervals.insert(pos, (seq, seq));
            }
        }
        self.compact_prefix();
        true
    }

    fn compact_prefix(&mut self) {
        while let Some(&(lo, hi)) = self.intervals.first() {
            if lo <= self.closed_prefix.saturating_add(1) {
                self.closed_prefix = self.closed_prefix.max(hi);
                self.intervals.remove(0);
            } else {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closed_seq_set_compacts_prefix_and_intervals_without_closing_gaps() {
        let mut s = ClosedSeqSet::default();
        assert!(!s.contains(1));
        assert!(s.insert(5));
        assert!(s.contains(5));
        assert!(!s.contains(4));
        assert!(!s.contains(6));
        assert!(!s.insert(5)); // idempotent

        assert!(s.insert(3));
        assert_eq!(s.intervals, vec![(3, 3), (5, 5)]);
        assert!(s.insert(4)); // merges (3,3) and (5,5) into (3,5)
        assert_eq!(s.closed_prefix, 0);
        assert_eq!(s.intervals, vec![(3, 5)]);

        assert!(s.insert(1));
        assert_eq!(s.closed_prefix, 1);
        assert_eq!(s.intervals, vec![(3, 5)]);
        assert!(!s.contains(2)); // gap 2 stays open!

        assert!(s.insert(2)); // bridges gap -> collapses everything into closed_prefix = 5!
        assert_eq!(s.closed_prefix, 5);
        assert!(s.intervals.is_empty());
        for seq in 1..=5 {
            assert!(s.contains(seq));
        }
        assert!(!s.contains(6));
    }
}

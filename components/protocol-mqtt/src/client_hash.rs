//! Deterministic ClientID hash sharding and MQTT KV bootstrap topology helpers.
//!
//! All per-ClientID MQTT namespaces share one version-independent 64-bit hash
//! (`FNV-1a` + Murmur3 `fmix64` avalanche finalizer):
//! - `NS_WILL = 3` and `NS_SESSION = 4` use a 256-bucket 2-hex-char prefix (`"00".."ff"`),
//!   preserving arbitrary physical range split points without key-format migration.
//! - `NS_INDEX = 6` uses a fixed compile-time [`INDEX_SHARD_COUNT`] (`30` logical shards,
//!   `"00".."1d"`), which divides evenly across 2, 3, 5, 6, 10, 15, and 30 PartitionServer hosts
//!   while keeping background discovery scan fan-out bounded.

use bytes::{BufMut, Bytes, BytesMut};
use partition_client::control::PartitionSpec;
use partition_client::{PartitionId, PartitionKey, RangePartition, TableId};
use uuid::Uuid;

use crate::index_store::{NS_INDEX, NS_SHARE_CURSOR};
use crate::session_store::NS_SESSION;

/// Fixed compile-time logical shard count for `NS_INDEX = 6` (`"00".."1d"`).
///
/// Chosen to divide evenly across 2, 3, 5, 6, 10, 15, and 30 PS hosts (0% hot-range skew).
/// Changing this constant is a breaking KV key-format change.
pub const INDEX_SHARD_COUNT: u8 = 30;

/// Fixed byte length of both bucket (`"00".."ff"`) and index-shard (`"00".."1d"`) prefixes.
pub const SHARD_PREFIX_LEN: usize = 2;

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

#[inline]
fn encode_hex_byte(b: u8) -> [u8; 2] {
    [HEX_LOWER[(b >> 4) as usize], HEX_LOWER[(b & 0x0f) as usize]]
}

#[inline]
fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

#[inline]
fn decode_hex_byte(hi: u8, lo: u8) -> Option<u8> {
    Some((decode_hex_nibble(hi)? << 4) | decode_hex_nibble(lo)?)
}

/// Stable, version-independent 64-bit hash over `client_id` (`FNV-1a` + Murmur3 `fmix64`).
///
/// Never replace with `std::collections::hash_map::DefaultHasher` (not guaranteed stable).
#[inline]
pub fn hash_client_id(client_id: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in client_id.as_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^= h >> 33;
    h
}

/// 256-way logical bucket (`0x00..=0xff`) for `NS_SESSION` and `NS_WILL`.
#[inline]
pub fn client_bucket(client_id: &str) -> u8 {
    (hash_client_id(client_id) >> 56) as u8
}

/// 2-byte lowercase ASCII hex bucket prefix (`"00".."ff"`) for `NS_SESSION` and `NS_WILL`.
#[inline]
pub fn client_bucket_prefix(client_id: &str) -> [u8; SHARD_PREFIX_LEN] {
    encode_hex_byte(client_bucket(client_id))
}

/// Encode `bucket[2] || client_id` partition key bytes for `NS_SESSION` and `NS_WILL`.
pub fn client_bucket_key_bytes(client_id: &str) -> Bytes {
    let prefix = client_bucket_prefix(client_id);
    let mut buf = BytesMut::with_capacity(SHARD_PREFIX_LEN + client_id.len());
    buf.put_slice(&prefix);
    buf.put_slice(client_id.as_bytes());
    buf.freeze()
}

/// Decode and validate a `bucket[2] || client_id` partition key from `NS_SESSION` or `NS_WILL`.
pub fn parse_client_bucket_key(raw: &[u8]) -> Option<&str> {
    if raw.len() <= SHARD_PREFIX_LEN {
        return None;
    }
    let cid = std::str::from_utf8(&raw[SHARD_PREFIX_LEN..]).ok()?;
    (client_bucket_prefix(cid) == raw[..SHARD_PREFIX_LEN]).then_some(cid)
}

/// Deterministic `NS_INDEX` logical shard ID in `0..INDEX_SHARD_COUNT`.
#[inline]
pub fn index_shard(client_id: &str) -> u8 {
    (hash_client_id(client_id) % u64::from(INDEX_SHARD_COUNT)) as u8
}

/// 2-byte lowercase ASCII hex prefix (`"00".."1d"`) for an `NS_INDEX` logical shard.
#[inline]
pub fn index_shard_prefix(shard: u8) -> [u8; SHARD_PREFIX_LEN] {
    debug_assert!(shard < INDEX_SHARD_COUNT, "invalid index shard {shard}");
    encode_hex_byte(shard)
}

/// 2-byte lowercase ASCII hex prefix for `client_id`'s `NS_INDEX` shard.
#[inline]
pub fn client_index_shard_prefix(client_id: &str) -> [u8; SHARD_PREFIX_LEN] {
    index_shard_prefix(index_shard(client_id))
}

/// Parse and validate the leading 2-byte `NS_INDEX` shard prefix, returning `(shard, rest)`.
#[inline]
pub fn parse_index_shard_prefix(raw: &[u8]) -> Option<(u8, &[u8])> {
    if raw.len() < SHARD_PREFIX_LEN {
        return None;
    }
    let shard = decode_hex_byte(raw[0], raw[1])?;
    (shard < INDEX_SHARD_COUNT).then_some((shard, &raw[SHARD_PREFIX_LEN..]))
}

/// Build a balanced, contiguous `TableId` range map covering `NS 1..=6` with logical shards
/// decoupled from physical ranges.
///
/// Returns `(PartitionSpec, host_slot)` pairs in strictly ascending key order:
/// - For `num_hosts == 1`: 1 range covering `(-inf .. +inf)` on host `0`.
/// - For `num_hosts >= 2`: 1 cold `NS_NORMAL..NS_SESSION` range (grouping `NS_NORMAL`,
///   `NS_SYSTEM`, and `NS_WILL`—`NS_WILL` keys are already bucket-prefixed `"00".."ff"` so
///   `NS_WILL` can be split into dedicated ranges later with zero key migration), `num_hosts`
///   `NS_SESSION` ranges (1 per host), 1 cold `NS_SHARE_CURSOR` range, and
///   `min(num_hosts, INDEX_SHARD_COUNT)` `NS_INDEX` ranges (1 per host), so every PS host
///   receives exactly 1 `NS_SESSION` range and 1 `NS_INDEX` range with 0% hot-range skew on
///   3- and 5-host clusters.
pub fn build_mqtt_bootstrap_ranges(
    num_hosts: usize,
    table: TableId,
    binding_template: &str,
) -> Vec<(PartitionSpec, usize)> {
    assert!(num_hosts >= 1, "expected at least 1 PS host");

    let make_spec =
        |id: u64, lower: Option<PartitionKey>, upper: Option<PartitionKey>| PartitionSpec {
            range: RangePartition {
                id: PartitionId(id),
                table,
                lower,
                upper,
            },
            generation: Uuid::new_v4(),
            binding: binding_template.replace("{id}", &id.to_string()),
            managed_failover: true,
        };

    if num_hosts == 1 {
        return vec![(make_spec(1, None, None), 0)];
    }

    let mut out = Vec::with_capacity(2 + num_hosts + num_hosts.min(INDEX_SHARD_COUNT as usize));
    let mut next_id = 1u64;

    // Cold range: NS_NORMAL, NS_SYSTEM, NS_WILL.
    out.push((
        make_spec(
            next_id,
            None,
            Some(PartitionKey::new(NS_SESSION, Bytes::new())),
        ),
        0,
    ));
    next_id += 1;

    // Hot NS_SESSION ranges: 1 per host across 256 buckets ("00".."ff").
    for i in 0..num_hosts {
        let lower = if i == 0 {
            PartitionKey::new(NS_SESSION, Bytes::new())
        } else {
            let b = ((256 * i) / num_hosts) as u8;
            PartitionKey::new(NS_SESSION, Bytes::copy_from_slice(&encode_hex_byte(b)))
        };
        let upper = if i + 1 == num_hosts {
            PartitionKey::new(NS_SHARE_CURSOR, Bytes::new())
        } else {
            let b = ((256 * (i + 1)) / num_hosts) as u8;
            PartitionKey::new(NS_SESSION, Bytes::copy_from_slice(&encode_hex_byte(b)))
        };
        out.push((make_spec(next_id, Some(lower), Some(upper)), i));
        next_id += 1;
    }

    // Cold NS_SHARE_CURSOR range (placed on host 1 to balance total range count).
    out.push((
        make_spec(
            next_id,
            Some(PartitionKey::new(NS_SHARE_CURSOR, Bytes::new())),
            Some(PartitionKey::new(NS_INDEX, Bytes::new())),
        ),
        1 % num_hosts,
    ));
    next_id += 1;

    // Hot NS_INDEX ranges: 1 per host across INDEX_SHARD_COUNT logical shards ("00".."1d").
    let index_ranges = num_hosts.min(INDEX_SHARD_COUNT as usize);
    for i in 0..index_ranges {
        let lower = if i == 0 {
            PartitionKey::new(NS_INDEX, Bytes::new())
        } else {
            let s = ((INDEX_SHARD_COUNT as usize * i) / index_ranges) as u8;
            PartitionKey::new(NS_INDEX, Bytes::copy_from_slice(&index_shard_prefix(s)))
        };
        let upper = if i + 1 == index_ranges {
            None
        } else {
            let s = ((INDEX_SHARD_COUNT as usize * (i + 1)) / index_ranges) as u8;
            Some(PartitionKey::new(
                NS_INDEX,
                Bytes::copy_from_slice(&index_shard_prefix(s)),
            ))
        };
        out.push((make_spec(next_id, Some(lower), upper), i));
        next_id += 1;
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::will::covers_mqtt_objects;

    #[test]
    fn hash_vectors_are_stable_and_prefixes_roundtrip() {
        // Golden hash vector guards against accidental breaking hash changes.
        assert_eq!(hash_client_id("device-000001"), 8_106_918_177_877_711_178);
        assert_eq!(hash_client_id("c1"), hash_client_id("c1"));
        assert_ne!(hash_client_id("c1"), hash_client_id("c2"));

        for cid in [
            "a",
            "device-000001",
            "000001-sensor",
            "Client-一",
            "b11-99999",
        ] {
            let key = client_bucket_key_bytes(cid);
            assert_eq!(parse_client_bucket_key(&key), Some(cid));

            let mut tampered = key.to_vec();
            tampered[0] = if tampered[0] == b'0' { b'1' } else { b'0' };
            assert_eq!(parse_client_bucket_key(&tampered), None);

            let shard = index_shard(cid);
            assert!(shard < INDEX_SHARD_COUNT);
            let mut idx_key = Vec::with_capacity(2 + 1 + cid.len());
            idx_key.extend_from_slice(&index_shard_prefix(shard));
            idx_key.push(b'C');
            idx_key.extend_from_slice(cid.as_bytes());
            let (parsed_shard, rest) = parse_index_shard_prefix(&idx_key).unwrap();
            assert_eq!(parsed_shard, shard);
            assert_eq!(rest[0], b'C');
            assert_eq!(&rest[1..], cid.as_bytes());
        }

        assert_eq!(parse_client_bucket_key(b""), None);
        assert_eq!(parse_client_bucket_key(b"00"), None);
        assert_eq!(parse_index_shard_prefix(b""), None);
        assert_eq!(parse_index_shard_prefix(b"1eCfoo"), None); // 0x1e == 30 out of bounds
        assert_eq!(parse_index_shard_prefix(b"0ACfoo"), None); // uppercase rejected
    }

    #[test]
    fn uniform_distribution_over_common_prefix_suffix_and_numeric_ids() {
        let fleets: [(&str, Vec<String>); 3] = [
            (
                "common-prefix",
                (0..30_000).map(|i| format!("device-{i:06}")).collect(),
            ),
            (
                "common-suffix",
                (0..30_000).map(|i| format!("{i:06}-sensor")).collect(),
            ),
            ("numeric", (0..30_000).map(|i| i.to_string()).collect()),
        ];

        for (label, ids) in fleets {
            let mut shard_counts = [0usize; INDEX_SHARD_COUNT as usize];
            let mut bucket_quarters = [0usize; 4];
            for cid in &ids {
                shard_counts[index_shard(cid) as usize] += 1;
                let b = client_bucket(cid);
                bucket_quarters[(b >> 6) as usize] += 1;
            }
            let min_s = *shard_counts.iter().min().unwrap();
            let max_s = *shard_counts.iter().max().unwrap();
            // Expected mean = 1000 per shard; allow generous +/-15% bound for deterministic check.
            assert!(
                min_s >= 850 && max_s <= 1150,
                "{label} index shard skew too high: min={min_s}, max={max_s}, counts={shard_counts:?}"
            );
            for (q, &cnt) in bucket_quarters.iter().enumerate() {
                assert!(
                    (7000..=8000).contains(&cnt),
                    "{label} bucket quarter {q} skewed: {cnt}"
                );
            }
        }
    }

    #[test]
    fn bootstrap_ranges_cover_mqtt_objects_and_balance_hot_ranges() {
        for (hosts, expected_ranges) in [(1, 1), (3, 8), (5, 12)] {
            let table = TableId(1);
            let plan = build_mqtt_bootstrap_ranges(hosts, table, "memory://range-{id}");
            assert_eq!(plan.len(), expected_ranges);
            assert!(plan.first().unwrap().0.range.lower.is_none());
            assert!(plan.last().unwrap().0.range.upper.is_none());
            for pair in plan.windows(2) {
                assert_eq!(pair[0].0.range.upper, pair[1].0.range.lower);
            }
            assert!(covers_mqtt_objects(
                table,
                plan.iter().map(|(spec, _)| &spec.range)
            ));
            if hosts > 1 {
                let mut sess_per_host = vec![0usize; hosts];
                let mut idx_per_host = vec![0usize; hosts];
                for (spec, slot) in &plan {
                    match spec.range.lower.as_ref().map(|k| k.namespace) {
                        Some(NS_SESSION) => sess_per_host[*slot] += 1,
                        Some(NS_INDEX) => idx_per_host[*slot] += 1,
                        _ => {}
                    }
                }
                assert!(sess_per_host.iter().all(|&c| c == 1));
                assert!(idx_per_host.iter().all(|&c| c == 1));
            }
        }
    }
}

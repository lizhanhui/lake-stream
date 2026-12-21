//! Optional heartbeat payloads; allocation hints are volatile, not Raft state.
use crate::fb::lake_stream::rpc as fb;
use bytes::Bytes;
use flatbuffers::FlatBufferBuilder;
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArenaReport {
    pub limit: u64,
    pub windows: u64,
}

impl ArenaReport {
    pub fn remaining(self) -> u64 {
        if self.limit == 0 {
            u64::MAX
        } else {
            self.limit.saturating_sub(self.windows)
        }
    }

    pub fn multiplier(self) -> u32 {
        if self.limit == 0 || self.windows == 0 {
            return u32::MAX;
        }
        ((self.limit - self.limit.div_ceil(4)) / self.windows).clamp(1, u64::from(u32::MAX)) as u32
    }

    pub fn encode(self) -> Bytes {
        let mut b = FlatBufferBuilder::new();
        let root = fb::ArenaReport::create(
            &mut b,
            &fb::ArenaReportArgs {
                limit: self.limit,
                windows: self.windows,
            },
        );
        b.finish(root, None);
        Bytes::copy_from_slice(b.finished_data())
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let report = flatbuffers::root::<fb::ArenaReport>(bytes).ok()?;
        Some(Self {
            limit: report.limit(),
            windows: report.windows(),
        })
    }
}

pub fn encode_hints<'a>(hints: impl Iterator<Item = (&'a str, u32)>) -> Bytes {
    let mut b = FlatBufferBuilder::new();
    let items: Vec<_> = hints
        .map(|(addr, multiplier)| {
            let addr = b.create_string(addr);
            fb::ArenaHint::create(
                &mut b,
                &fb::ArenaHintArgs {
                    addr: Some(addr),
                    multiplier,
                },
            )
        })
        .collect();
    let items = b.create_vector(&items);
    let root = fb::ArenaHints::create(&mut b, &fb::ArenaHintsArgs { items: Some(items) });
    b.finish(root, None);
    Bytes::copy_from_slice(b.finished_data())
}

pub fn decode_hints(bytes: &[u8]) -> Option<HashMap<String, u32>> {
    let hints = flatbuffers::root::<fb::ArenaHints>(bytes).ok()?;
    Some(
        hints
            .items()?
            .iter()
            .filter_map(|h| Some((h.addr()?.to_owned(), h.multiplier().max(1))))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replica_density_tiers_and_heartbeat_roundtrip() {
        for (count, min, tier) in [
            (25, 8, 64),
            (50, 8, 32),
            (125, 8, 16),
            (250, 8, 8),
            (500, 4, 4),
        ] {
            let report = ArenaReport {
                limit: 12 * 1024,
                windows: count * 4 * min,
            };
            assert_eq!(ArenaReport::decode(&report.encode()), Some(report));
            let hints = encode_hints([("peer", report.multiplier())].into_iter());
            let multiplier = decode_hints(&hints).unwrap()["peer"];
            assert_eq!(
                (min as u32 * multiplier).min(64).ilog2(),
                (tier as u32).ilog2()
            );
        }
        assert!(decode_hints(&[]).is_none());
        assert!(ArenaReport::decode(&[]).is_none());
    }
}

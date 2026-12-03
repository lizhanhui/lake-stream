# TODO

## Proactive Primary Self-Healing for Quarantined / Stalled Minority Secondaries

### Context
With Model 1 (unified 0-bump `RF >= 3` Secondary isolation across `Planned`, `Panic`, and `heartbeat_checker`), when a Secondary (`en-1`) drains on an `N <= RF` cluster (`[P: en-0, S1: en-1, S2: en-2]`), the epoch is left intact assuming `en-0 + en-2` can immediately serve write quorum.

Because Lake Stream has no within-epoch replication replay, if `en-2` experienced a transient TCP reset or full `DownstreamSender` drop earlier in the epoch, `en-2` calls `quarantine_forwarding(stream_id, epoch)` and stops returning `Watermark`s for the rest of that epoch. While `en-1` is healthy, `en-0 + en-1` silently satisfies write quorum and `en-2` keeps heartbeating `Alive` to Stream Manager — so neither SM nor clients notice until `en-1` drains or fails, causing a `replication_timeout_ms` (`500 ms`) stall before client retry bumps the epoch.

### Goal (Pangu-style 2-of-3 Healing)
Have the Primary proactively detect and heal quarantined or persistently stalled minority Secondaries on `RF >= 3` streams:
- Track per-secondary watermark progress / last-advance timestamp on `AckQueue` (`components/extent-node/src/ack_queue.rs`) alongside the stream's quorum committed offset.
- When a Secondary lags behind the quorum frontier without advancing for a configurable grace period (e.g., a few seconds while writes are active, or immediately upon receiving an explicit quarantine/error signal from the Secondary), Primary notifies Stream Manager (or triggers a rate-limited proactive `SealStreamManager`) to bump the epoch and clear the Secondary's quarantine via `RegisterExtent`.
- Rate-limit / back off healing seals so an actually down or partitioned Secondary does not cause a seal storm when no spare healthy node exists.

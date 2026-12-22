//! Optional versioned scheduling telemetry on HeartbeatAck / Heartbeat payloads.
//! An absent request or a peer that does not understand it means no samples.
use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::Deserialize;

pub const REQUEST: &[u8] = b"LS-SCHEDULE-3";
pub const MAX_SAMPLES: usize = 64;
pub const WINDOW_SECS: u64 = 10;
const HEADER_LEN: usize = 125;
const STREAM_ENTRY_LEN: usize = 45;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleMode {
    #[default]
    Off,
    Observe,
    Enforce,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ScheduleConfig {
    pub mode: ScheduleMode,
    /// Optional cluster-wide fallback ingest budget (bytes/s) used for nodes
    /// that do not report their own per-node ingest limit or NIC bandwidth.
    pub ingest_bytes_per_sec: u64,
    /// Optional cluster-wide fallback outbound budget (bytes/s) used for nodes
    /// that do not report their own per-node outbound limit or NIC bandwidth.
    pub outbound_bytes_per_sec: u64,
    /// Empty means all eligible S3 streams in observe mode only.
    pub stream_ids: Vec<u32>,
}

impl ScheduleConfig {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.mode == ScheduleMode::Off {
            return Ok(());
        }
        if (self.ingest_bytes_per_sec == 0) != (self.outbound_bytes_per_sec == 0) {
            return Err(
                "scheduling fallback budgets must specify both ingest and outbound, or leave both 0 to use per-node budgets",
            );
        }
        if self.mode == ScheduleMode::Enforce && self.stream_ids.is_empty() {
            return Err("schedule.enforce requires an explicit stream_ids allowlist");
        }
        Ok(())
    }
}

/// Hardware capabilities and live resource pressure reported by an ExtentNode
/// so StreamManager can balance accurately across heterogeneous spot instances.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeResources {
    /// Total host physical memory in bytes.
    pub memory_total_bytes: u64,
    /// Currently available host memory in bytes.
    pub memory_available_bytes: u64,
    /// Logical CPU cores available to this ExtentNode.
    pub cpu_cores: u16,
    /// Host CPU utilization in basis points (`0..=10_000`, `10_000` = 100%).
    pub cpu_utilization_bps: u16,
    /// Sustainable NIC link bandwidth in bytes/s (configured or auto-detected; `0` = unknown).
    pub nic_bandwidth_bytes_per_sec: u64,
    /// Optional explicit per-node sustainable ingest budget in bytes/s (`0` = derive).
    pub ingest_limit_bytes_per_sec: u64,
    /// Optional explicit per-node sustainable outbound budget in bytes/s (`0` = derive).
    pub outbound_limit_bytes_per_sec: u64,
    /// Whether a local Disk/EBS journal is attached and healthy.
    pub journal_available: bool,
    /// Local Disk/EBS journal ring capacity in bytes (`0` when unavailable).
    pub journal_capacity_bytes: u64,
    /// Local Disk/EBS journal ring utilization in basis points (`0..=10_000`).
    pub journal_utilization_bps: u16,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamLoad {
    pub stream: u32,
    pub epoch: u32,
    pub extent: u32,
    pub role: u8,
    pub rate: u64,
    pub ops: u64,
    pub filled: u64,
    pub capacity: u32,
    pub age_secs: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LoadReport {
    pub incarnation: u64,
    pub sequence: u64,
    pub elapsed_ms: u64,
    pub primary: u64,
    pub secondary: u64,
    pub outbound: u64,
    pub arena_used: u64,
    pub arena_limit: u64,
    pub flush_backlog: u32,
    pub resources: NodeResources,
    pub impaired: bool,
    pub streams: Vec<StreamLoad>,
}

impl LoadReport {
    pub fn encode(&self) -> Bytes {
        let count = self.streams.len().min(MAX_SAMPLES);
        let mut b = BytesMut::with_capacity(REQUEST.len() + HEADER_LEN + STREAM_ENTRY_LEN * count);
        b.extend_from_slice(REQUEST);
        for value in [
            self.incarnation,
            self.sequence,
            self.elapsed_ms,
            self.primary,
            self.secondary,
            self.outbound,
            self.arena_used,
            self.arena_limit,
        ] {
            b.put_u64(value);
        }
        b.put_u32(self.flush_backlog);
        let r = &self.resources;
        b.put_u64(r.memory_total_bytes);
        b.put_u64(r.memory_available_bytes);
        b.put_u16(r.cpu_cores);
        b.put_u16(r.cpu_utilization_bps);
        b.put_u64(r.nic_bandwidth_bytes_per_sec);
        b.put_u64(r.ingest_limit_bytes_per_sec);
        b.put_u64(r.outbound_limit_bytes_per_sec);
        b.put_u8(r.journal_available.into());
        b.put_u64(r.journal_capacity_bytes);
        b.put_u16(r.journal_utilization_bps);
        b.put_u8(self.impaired.into());
        b.put_u8(count as u8);
        for s in self.streams.iter().take(MAX_SAMPLES) {
            b.put_u32(s.stream);
            b.put_u32(s.epoch);
            b.put_u32(s.extent);
            b.put_u8(s.role);
            b.put_u64(s.rate);
            b.put_u64(s.ops);
            b.put_u64(s.filled);
            b.put_u32(s.capacity);
            b.put_u32(s.age_secs);
        }
        b.freeze()
    }

    pub fn decode(payload: &[u8]) -> Option<Self> {
        let mut b = payload.strip_prefix(REQUEST)?;
        if b.len() < HEADER_LEN {
            return None;
        }
        let mut report = Self {
            incarnation: b.get_u64(),
            sequence: b.get_u64(),
            elapsed_ms: b.get_u64(),
            primary: b.get_u64(),
            secondary: b.get_u64(),
            outbound: b.get_u64(),
            arena_used: b.get_u64(),
            arena_limit: b.get_u64(),
            flush_backlog: b.get_u32(),
            resources: NodeResources {
                memory_total_bytes: b.get_u64(),
                memory_available_bytes: b.get_u64(),
                cpu_cores: b.get_u16(),
                cpu_utilization_bps: b.get_u16(),
                nic_bandwidth_bytes_per_sec: b.get_u64(),
                ingest_limit_bytes_per_sec: b.get_u64(),
                outbound_limit_bytes_per_sec: b.get_u64(),
                journal_available: b.get_u8() != 0,
                journal_capacity_bytes: b.get_u64(),
                journal_utilization_bps: b.get_u16(),
            },
            impaired: b.get_u8() != 0,
            streams: Vec::new(),
        };
        let count = b.get_u8() as usize;
        if count > MAX_SAMPLES || b.len() != STREAM_ENTRY_LEN * count {
            return None;
        }
        report.streams.reserve(count);
        for _ in 0..count {
            report.streams.push(StreamLoad {
                stream: b.get_u32(),
                epoch: b.get_u32(),
                extent: b.get_u32(),
                role: b.get_u8(),
                rate: b.get_u64(),
                ops: b.get_u64(),
                filled: b.get_u64(),
                capacity: b.get_u32(),
                age_secs: b.get_u32(),
            });
        }
        Some(report)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn negotiated_reports_are_bounded_and_exact() {
        let sample = StreamLoad {
            stream: 1,
            epoch: 2,
            extent: 3,
            role: 0,
            rate: 4,
            ops: 9,
            filled: 5,
            capacity: 6,
            age_secs: 600,
        };
        let mut report = LoadReport {
            incarnation: 7,
            sequence: 8,
            elapsed_ms: 10_000,
            flush_backlog: 3,
            resources: NodeResources {
                memory_total_bytes: 64 * 1024 * 1024 * 1024,
                memory_available_bytes: 48 * 1024 * 1024 * 1024,
                cpu_cores: 16,
                cpu_utilization_bps: 3_500,
                nic_bandwidth_bytes_per_sec: 1_250_000_000,
                ingest_limit_bytes_per_sec: 400 * 1024 * 1024,
                outbound_limit_bytes_per_sec: 800 * 1024 * 1024,
                journal_available: true,
                journal_capacity_bytes: 10 * 1024 * 1024 * 1024,
                journal_utilization_bps: 1_200,
            },
            streams: vec![sample; MAX_SAMPLES + 1],
            ..Default::default()
        };
        let bytes = report.encode();
        report.streams.truncate(MAX_SAMPLES);
        assert_eq!(LoadReport::decode(&bytes), Some(report));
        assert!(bytes.len() < 32768);
        for len in 0..bytes.len() {
            assert!(LoadReport::decode(&bytes[..len]).is_none());
        }
    }

    #[test]
    fn enforce_requires_consistent_budgets_and_canary_streams() {
        let mut cfg = ScheduleConfig::default();
        assert_eq!(cfg.mode, ScheduleMode::Off);
        assert!(cfg.validate().is_ok());

        // Zero fallback budgets are valid when ENs advertise per-node specs/NIC limits.
        cfg.mode = ScheduleMode::Observe;
        assert!(cfg.validate().is_ok());

        // Half-specified fallback budgets are rejected.
        cfg.ingest_bytes_per_sec = 100;
        assert!(cfg.validate().is_err());
        cfg.outbound_bytes_per_sec = 100;
        assert!(cfg.validate().is_ok());

        // Enforce always requires an explicit stream allowlist.
        cfg.mode = ScheduleMode::Enforce;
        assert!(cfg.validate().is_err());
        cfg.stream_ids.push(1);
        assert!(cfg.validate().is_ok());
    }
}

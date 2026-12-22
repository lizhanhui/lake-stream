//! Local OS hardware fallback and enrichment (CPU cores, RAM, Linux sysfs NIC speed).

use crate::HostSpec;

/// Fill in any hardware fields (`cpu_cores`, `memory_total_bytes`,
/// `nic_ingress_bytes_per_sec`, `nic_egress_bytes_per_sec`, `architecture`)
/// that were not directly provided by the cloud vendor's IMDS API.
pub fn enrich_from_local_os(spec: &mut HostSpec) {
    if spec.cpu_cores.is_none() {
        spec.cpu_cores = detect_cpu_cores();
    }
    if spec.memory_total_bytes.is_none() {
        spec.memory_total_bytes = detect_memory_total_bytes();
    }
    if spec.architecture.is_none() {
        spec.architecture = Some(std::env::consts::ARCH.to_owned());
    }
    if (spec.nic_ingress_bytes_per_sec.is_none() || spec.nic_egress_bytes_per_sec.is_none())
        && let Some(nic_bw) = detect_nic_bandwidth_bytes_per_sec()
    {
        spec.nic_ingress_bytes_per_sec.get_or_insert(nic_bw);
        spec.nic_egress_bytes_per_sec.get_or_insert(nic_bw);
    }
}

/// Detect logical CPU cores available to this process (respecting Linux cgroup
/// quotas via `std::thread::available_parallelism`).
pub fn detect_cpu_cores() -> Option<u16> {
    std::thread::available_parallelism()
        .ok()
        .map(|n| n.get().min(usize::from(u16::MAX)) as u16)
}

/// Detect total host physical memory from `/proc/meminfo` on Linux.
pub fn detect_memory_total_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let content = std::fs::read_to_string("/proc/meminfo").ok()?;
        parse_proc_meminfo_total(&content)
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(any(target_os = "linux", test))]
pub(crate) fn parse_proc_meminfo_total(content: &str) -> Option<u64> {
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kib.saturating_mul(1024));
        }
    }
    None
}

/// Best-effort Linux NIC link speed auto-detection from `/sys/class/net/*/speed`.
pub fn detect_nic_bandwidth_bytes_per_sec() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        detect_nic_bandwidth_from_sysfs(std::path::Path::new("/sys/class/net"))
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(any(target_os = "linux", test))]
pub(crate) fn detect_nic_bandwidth_from_sysfs(net_dir: &std::path::Path) -> Option<u64> {
    let entries = std::fs::read_dir(net_dir).ok()?;
    let mut best_mbps = 0u64;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == "lo" || name.starts_with("docker") || name.starts_with("veth") {
            continue;
        }
        let dir = entry.path();
        let operstate = std::fs::read_to_string(dir.join("operstate"))
            .unwrap_or_default()
            .trim()
            .to_owned();
        if operstate != "up" {
            continue;
        }
        let Ok(raw_speed) = std::fs::read_to_string(dir.join("speed")) else {
            continue;
        };
        if let Ok(mbps) = raw_speed.trim().parse::<i64>()
            && mbps > 0
        {
            best_mbps = best_mbps.max(mbps as u64);
        }
    }
    (best_mbps > 0).then(|| best_mbps.saturating_mul(1_000_000) / 8)
}

//! JSON views and human-readable renderers for lsctl output.

use common::types::{
    EpochTransitionInfo, ExtentInfo, ExtentState, NodeDetail, NodeState, RepairStreamItem, StreamId,
};
use serde::Serialize;

#[derive(Serialize)]
struct ReplicaJson {
    node_addr: String,
    role: &'static str,
    role_id: u8,
    is_alive: bool,
}

#[derive(Serialize)]
pub(crate) struct ExtentJson {
    extent_id: u32,
    epoch: u32,
    state: &'static str,
    start_offset: u64,
    end_offset: u64,
    first_timestamp_ms: u64,
    max_timestamp_ms: u64,
    s3_key: Option<String>,
    replicas: Vec<ReplicaJson>,
}

#[derive(Serialize)]
pub(crate) struct StreamDescribeJson {
    pub(crate) stream_id: u32,
    pub(crate) extents: Vec<ExtentJson>,
}

#[derive(Serialize)]
pub(crate) struct IsolateWaitJson {
    pub(crate) isolate: NodeDetail,
    pub(crate) final_node: Option<NodeDetail>,
    pub(crate) drained: bool,
}

fn extent_state_str(state: ExtentState) -> &'static str {
    match state {
        ExtentState::Unspecified => "Unspecified",
        ExtentState::Mutable => "Mutable",
        ExtentState::Immutable => "Immutable",
        ExtentState::Flushed => "Flushed",
    }
}

pub(crate) fn to_extent_json(ext: &ExtentInfo) -> ExtentJson {
    ExtentJson {
        extent_id: ext.extent_id,
        epoch: ext.epoch.0,
        state: extent_state_str(ext.state),
        start_offset: ext.start_offset,
        end_offset: ext.end_offset,
        first_timestamp_ms: ext.first_timestamp_ms,
        max_timestamp_ms: ext.max_timestamp_ms,
        s3_key: ext.s3_key.clone(),
        replicas: ext
            .replicas
            .iter()
            .map(|r| ReplicaJson {
                node_addr: r.node_addr.clone(),
                role: if r.role == 0 { "Primary" } else { "Secondary" },
                role_id: r.role,
                is_alive: r.is_alive,
            })
            .collect(),
    }
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.1}GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1}MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1}KiB", b / KIB)
    } else {
        format!("{bytes}B")
    }
}

fn format_age_ms(age_ms: u64) -> String {
    if age_ms < 1_000 {
        format!("{age_ms}ms")
    } else if age_ms < 60_000 {
        format!("{:.1}s", age_ms as f64 / 1000.0)
    } else {
        format!("{}m{}s", age_ms / 60_000, (age_ms % 60_000) / 1000)
    }
}

#[optimize(size)]
fn print_table(headers: &[&str], rows: &[Vec<String>]) {
    let mut widths: Vec<usize> = headers.iter().map(|h| h.len()).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(cell.len());
            }
        }
    }
    let header_line: Vec<String> = headers
        .iter()
        .enumerate()
        .map(|(i, h)| format!("{:<width$}", h, width = widths[i]))
        .collect();
    println!("{}", header_line.join("  "));
    for row in rows {
        let line: Vec<String> = row
            .iter()
            .enumerate()
            .map(|(i, c)| format!("{:<width$}", c, width = widths[i]))
            .collect();
        println!("{}", line.join("  "));
    }
}

#[optimize(size)]
pub(crate) fn print_node_list_table(nodes: &[NodeDetail]) {
    if nodes.is_empty() {
        println!("No extent nodes registered.");
        return;
    }
    let headers = [
        "NODE_ID",
        "ADDR",
        "STATE",
        "AZ",
        "PG",
        "PRIM",
        "SEC",
        "SEALED_S3",
        "AT_RISK",
        "DRAIN_SAFE",
        "HB_AGE",
        "MEM_FREE/TOTAL",
    ];
    let rows: Vec<Vec<String>> = nodes
        .iter()
        .map(|n| {
            let mem = match n.metrics {
                Some(m) if m.total_memory_bytes > 0 => format!(
                    "{}/{}",
                    format_bytes(m.available_memory_bytes),
                    format_bytes(m.total_memory_bytes)
                ),
                _ => "-".to_string(),
            };
            vec![
                n.node_id.clone(),
                n.addr.clone(),
                n.state.as_str().to_string(),
                if n.availability_zone.is_empty() {
                    "-".to_string()
                } else {
                    n.availability_zone.clone()
                },
                if n.placement_group.is_empty() {
                    "-".to_string()
                } else {
                    n.placement_group.clone()
                },
                n.active_primary_count.to_string(),
                n.active_secondary_count.to_string(),
                n.unflushed_immutable_s3_count.to_string(),
                n.at_risk_immutable_s3_count.to_string(),
                n.drain_safe.to_string(),
                format_age_ms(n.last_heartbeat_age_ms),
                mem,
            ]
        })
        .collect();
    print_table(&headers, &rows);
}

#[optimize(size)]
pub(crate) fn print_node_detail(n: &NodeDetail) {
    println!("Node ID:               {}", n.node_id);
    println!("Address:               {}", n.addr);
    println!("State:                 {}", n.state);
    println!(
        "Drain Mode:            {}",
        n.drain_mode
            .map(|m| m.to_string())
            .unwrap_or_else(|| "-".to_string())
    );
    println!(
        "Availability Zone:     {}",
        if n.availability_zone.is_empty() {
            "-"
        } else {
            &n.availability_zone
        }
    );
    println!(
        "Placement Group:       {}",
        if n.placement_group.is_empty() {
            "-"
        } else {
            &n.placement_group
        }
    );
    println!("Incarnation ID:        {}", n.incarnation_id);
    println!("Journal Enabled:       {}", n.journal_enabled);
    println!("Heartbeat Interval:    {}ms", n.heartbeat_interval_ms);
    println!(
        "Last Heartbeat Age:    {}",
        format_age_ms(n.last_heartbeat_age_ms)
    );
    println!("Active Primaries:      {}", n.active_primary_count);
    println!("Active Secondaries:    {}", n.active_secondary_count);
    println!("Unflushed Sealed S3:   {}", n.unflushed_immutable_s3_count);
    println!("At-Risk Sealed S3:     {}", n.at_risk_immutable_s3_count);
    println!("Drain Safe:            {}", n.drain_safe);
    if n.state == NodeState::Draining && n.drain_safe && n.active_secondary_count > 0 {
        println!(
            "Note:                  {} quorum-safe RF>=3 secondary extent(s) kept intact for 0-bump drain",
            n.active_secondary_count
        );
    }
    if let Some(m) = n.metrics {
        println!(
            "Memory (Free / Total): {} / {}",
            format_bytes(m.available_memory_bytes),
            format_bytes(m.total_memory_bytes)
        );
        println!("Appends/sec:           {}", m.appends_per_sec);
        println!(
            "Bytes Written/sec:     {}/s",
            format_bytes(m.bytes_written_per_sec)
        );
        println!("Reported Extents:      {}", m.active_extent_count);
    }
}

fn format_replicas(ext: &ExtentInfo) -> String {
    if ext.replicas.is_empty() {
        return "-".to_string();
    }
    ext.replicas
        .iter()
        .map(|r| {
            let role = if r.role == 0 { "P" } else { "S" };
            let status = if r.is_alive { "up" } else { "down" };
            format!("{role}:{}({status})", r.node_addr)
        })
        .collect::<Vec<_>>()
        .join(",")
}

#[optimize(size)]
pub(crate) fn print_stream_table(stream_id: StreamId, extents: &[ExtentInfo]) {
    let latest_epoch = extents.first().map(|e| e.epoch.0).unwrap_or(0);
    println!(
        "Stream ID: {}  Latest Epoch: {}  Extents: {}",
        stream_id.0,
        latest_epoch,
        extents.len()
    );
    if extents.is_empty() {
        return;
    }
    let headers = [
        "EXTENT_ID",
        "EPOCH",
        "STATE",
        "START",
        "END",
        "FIRST_TS_MS",
        "MAX_TS_MS",
        "REPLICAS",
        "S3_KEY",
    ];
    let rows: Vec<Vec<String>> = extents
        .iter()
        .map(|e| {
            vec![
                e.extent_id.to_string(),
                e.epoch.0.to_string(),
                extent_state_str(e.state).to_string(),
                e.start_offset.to_string(),
                e.end_offset.to_string(),
                e.first_timestamp_ms.to_string(),
                e.max_timestamp_ms.to_string(),
                format_replicas(e),
                e.s3_key.as_deref().unwrap_or("-").to_string(),
            ]
        })
        .collect();
    print_table(&headers, &rows);
}

#[optimize(size)]
pub(crate) fn print_transitions_table(stream_id: StreamId, transitions: &[EpochTransitionInfo]) {
    println!(
        "Stream ID: {}  Epoch Transitions: {}",
        stream_id.0,
        transitions.len()
    );
    if transitions.is_empty() {
        return;
    }
    let headers = [
        "EPOCH",
        "KIND",
        "ACTIVATION",
        "PHASE2",
        "PREV_EXTENT",
        "PREV_RANGE",
        "NEW_EXTENT",
        "REG_ATT",
        "PHASE2_ATT",
        "AGE_SECS",
        "OWNER",
        "LAST_ERROR",
    ];
    let rows: Vec<Vec<String>> = transitions
        .iter()
        .map(|t| {
            vec![
                t.epoch.to_string(),
                t.kind.clone(),
                t.activation.clone(),
                t.phase2.clone(),
                t.prev_extent_id
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
                match (t.prev_start_offset, t.prev_end_offset) {
                    (Some(s), Some(e)) => format!("[{s},{e})"),
                    _ => "-".to_string(),
                },
                t.new_extent_id
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
                t.register_attempts.to_string(),
                t.phase2_attempts.to_string(),
                t.updated_age_secs.to_string(),
                t.owner.as_deref().unwrap_or("-").to_string(),
                t.last_error.as_deref().unwrap_or("-").to_string(),
            ]
        })
        .collect();
    print_table(&headers, &rows);

    for t in transitions {
        if t.events.is_empty() {
            continue;
        }
        println!("\nEvents epoch {} kind {} (newest first):", t.epoch, t.kind);
        let headers = ["AXIS", "FROM", "TO", "REASON", "ACTOR", "AGE_SECS"];
        let rows: Vec<Vec<String>> = t
            .events
            .iter()
            .map(|ev| {
                vec![
                    ev.axis.clone(),
                    ev.from_state.clone(),
                    ev.to_state.clone(),
                    ev.reason.as_deref().unwrap_or("-").to_string(),
                    ev.actor.as_deref().unwrap_or("-").to_string(),
                    ev.age_secs.to_string(),
                ]
            })
            .collect();
        print_table(&headers, &rows);
    }
}

#[optimize(size)]
pub(crate) fn print_repair_results_table(results: &[RepairStreamItem], dry_run: bool) {
    if results.is_empty() {
        if dry_run {
            println!("No stuck streams found.");
        } else {
            println!("No stuck streams repaired.");
        }
        return;
    }
    let headers = [
        "STREAM_ID",
        "NAME",
        "CLASS",
        "EPOCH",
        "END_OFFSET",
        "NEW_PRIMARY",
        "OUTCOME",
        "DATA_LOSS",
        "DETAIL",
    ];
    let rows: Vec<Vec<String>> = results
        .iter()
        .map(|r| {
            let epoch_col = if r.new_epoch != r.old_epoch {
                format!("{}->{}", r.old_epoch, r.new_epoch)
            } else {
                r.old_epoch.to_string()
            };
            let primary_col = if r.new_primary_addr.is_empty() {
                "-".to_string()
            } else {
                r.new_primary_addr.clone()
            };
            vec![
                r.stream_id.to_string(),
                r.stream_name.clone(),
                r.storage_class.as_str().to_string(),
                epoch_col,
                r.sealed_end_offset.to_string(),
                primary_col,
                r.outcome.as_str().to_string(),
                if r.data_loss { "yes" } else { "no" }.to_string(),
                r.detail.clone(),
            ]
        })
        .collect();
    print_table(&headers, &rows);
}

#[optimize(size)]
pub(crate) fn print_extent_detail(stream_id: StreamId, ext: &ExtentInfo) {
    println!("Stream ID:         {}", stream_id.0);
    println!("Extent ID:         {}", ext.extent_id);
    println!("Epoch:             {}", ext.epoch.0);
    println!("State:             {}", extent_state_str(ext.state));
    println!(
        "Offset Range:      [{}, {})",
        ext.start_offset, ext.end_offset
    );
    println!(
        "Timestamps (first/max): [{}, {}] ms",
        ext.first_timestamp_ms, ext.max_timestamp_ms
    );
    println!(
        "S3 Key:            {}",
        ext.s3_key.as_deref().unwrap_or("-")
    );
    println!("Replicas:");
    let headers = ["ROLE", "NODE_ADDR", "ALIVE"];
    let rows: Vec<Vec<String>> = ext
        .replicas
        .iter()
        .map(|r| {
            vec![
                if r.role == 0 {
                    "Primary".to_string()
                } else {
                    format!("Secondary({})", r.role)
                },
                r.node_addr.clone(),
                r.is_alive.to_string(),
            ]
        })
        .collect();
    print_table(&headers, &rows);
}

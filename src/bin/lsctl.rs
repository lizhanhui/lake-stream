use std::time::Duration;

use fastant::Instant;

use broker_core::routing::MqttPartitionStrategy;
use clap::{Args, Parser, Subcommand, ValueEnum};
use client::StreamClient;
use common::errors::StorageError;
use common::types::{
    EpochTransitionInfo, ExtentId, ExtentInfo, ExtentState, IsolateMode, IsolateNodeResult,
    NodeDetail, NodeState, StreamId,
};
use protocol_kafka::admin_client::KafkaAdminClient;
use serde::Serialize;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum OutputFormat {
    Table,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliIsolateMode {
    Planned,
    Panic,
}

impl From<CliIsolateMode> for IsolateMode {
    fn from(m: CliIsolateMode) -> Self {
        match m {
            CliIsolateMode::Planned => IsolateMode::Planned,
            CliIsolateMode::Panic => IsolateMode::Panic,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "lsctl",
    version,
    about = "Lake Stream cluster administration CLI",
    after_help = "\
EXAMPLES:
  # List all registered ExtentNodes
  lsctl --sm-addr 127.0.0.1:9800 describe extent-node

  # Inspect a specific ExtentNode, stream, or extent
  lsctl describe node en-1
  lsctl describe stream my-stream --count 10
  lsctl describe extent my-stream 1

  # Gracefully isolate an ExtentNode and wait until safe to stop/upgrade/reclaim
  lsctl isolate extent-node en-1 --wait --timeout 120

  # Return a Draining ExtentNode back to Alive without restarting
  lsctl unisolate en-1

  # Use LS_SM_ADDR (comma-separated for HA failover) with JSON output
  LS_SM_ADDR=10.0.0.1:9800,10.0.0.2:9800 lsctl -o json describe node"
)]
struct Cli {
    /// StreamManager TCP address(es), comma-separated for failover.
    #[arg(
        short = 's',
        long = "sm-addr",
        env = "LS_SM_ADDR",
        default_value = "127.0.0.1:9800",
        global = true
    )]
    sm_addr: String,

    /// lake-broker Kafka TCP address(es) for `binding` commands, comma-separated for failover.
    #[arg(
        short = 'b',
        long = "broker-addr",
        env = "LS_BROKER_ADDR",
        default_value = "127.0.0.1:9092",
        global = true
    )]
    broker_addr: String,

    /// Per-RPC timeout in milliseconds.
    #[arg(long = "timeout-ms", default_value_t = 10_000, global = true)]
    timeout_ms: u64,

    /// Output format (table or json).
    #[arg(
        short = 'o',
        long = "output",
        value_enum,
        default_value_t = OutputFormat::Table,
        global = true
    )]
    output: OutputFormat,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Inspect cluster resources (extent-node, stream, extent).
    #[command(
        visible_alias = "desc",
        after_help = "\
EXAMPLES:
  lsctl describe extent-node
  lsctl describe node en-1
  lsctl describe stream my-stream
  lsctl describe stream 42 --count 5
  lsctl describe extent my-stream 1"
    )]
    Describe {
        #[command(subcommand)]
        resource: DescribeResource,
    },
    /// Isolate an ExtentNode (Alive -> Draining) and fail over its active streams.
    #[command(after_help = "\
EXAMPLES:
  # Planned evacuation (default): skips under-quorum streams without fencing
  lsctl isolate en-1
  lsctl isolate extent-node 10.0.0.11:9801 --wait --timeout 120

  # Panic / Spot-reclaim evacuation: seals under-quorum streams SealedOnly and
  # offloads Primary sealed S3 flushes to a healthy Secondary peer
  lsctl isolate en-1 --mode panic --wait --timeout 60

  # Script-friendly JSON output (exits 0 only when fully drained, non-zero on timeout or node death)
  lsctl -o json isolate en-1 --mode panic --wait")]
    Isolate(IsolateArgs),
    /// Return a Draining ExtentNode back to Alive.
    #[command(after_help = "\
EXAMPLES:
  lsctl unisolate en-1
  lsctl unisolate extent-node 10.0.0.11:9801")]
    Unisolate(UnisolateArgs),
    /// Manage MQTT-to-Kafka exchange bindings on a Kafka topic.
    #[command(
        visible_alias = "bind",
        after_help = "\
EXAMPLES:
  lsctl --broker-addr 127.0.0.1:9092 binding list iot.home
  lsctl binding add iot.home \"home/+/temperature\" \"garage/#\" --partition-key client_id
  lsctl binding remove iot.home \"garage/#\"
  lsctl binding set iot.home \"home/#\"
  lsctl binding set iot.home --clear"
    )]
    Binding {
        #[command(subcommand)]
        action: BindingAction,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliPartitionKey {
    Topic,
    #[value(name = "client_id", alias = "clientid")]
    ClientId,
    #[value(name = "round_robin", alias = "roundrobin")]
    RoundRobin,
}

impl From<CliPartitionKey> for MqttPartitionStrategy {
    fn from(k: CliPartitionKey) -> Self {
        match k {
            CliPartitionKey::Topic => MqttPartitionStrategy::Topic,
            CliPartitionKey::ClientId => MqttPartitionStrategy::ClientId,
            CliPartitionKey::RoundRobin => MqttPartitionStrategy::RoundRobin,
        }
    }
}

#[derive(Debug, Subcommand)]
enum BindingAction {
    /// List default 1:1 and exchange MQTT bindings for a Kafka topic.
    List {
        /// Kafka topic name.
        topic: String,
    },
    /// Append one or more MQTT subscription filters to a Kafka topic.
    Add {
        /// Kafka topic name.
        topic: String,
        /// MQTT topic filter(s) (supporting '+' and '#').
        #[arg(required = true)]
        filters: Vec<String>,
        /// Optional MQTT -> Kafka partition key strategy.
        #[arg(long = "partition-key", value_enum)]
        partition_key: Option<CliPartitionKey>,
    },
    /// Remove one or more MQTT subscription filters from a Kafka topic.
    Remove {
        /// Kafka topic name.
        topic: String,
        /// MQTT topic filter(s) to remove.
        #[arg(required = true)]
        filters: Vec<String>,
    },
    /// Replace or clear all exchange MQTT bindings on a Kafka topic.
    Set {
        /// Kafka topic name.
        topic: String,
        /// Replacement MQTT topic filter(s).
        filters: Vec<String>,
        /// Clear all non-default exchange bindings on this topic.
        #[arg(long = "clear", default_value_t = false)]
        clear: bool,
        /// Optional MQTT -> Kafka partition key strategy.
        #[arg(long = "partition-key", value_enum)]
        partition_key: Option<CliPartitionKey>,
    },
}

#[derive(Debug, Subcommand)]
enum DescribeResource {
    /// Describe one ExtentNode (by node_id or addr) or list all registered nodes.
    #[command(name = "extent-node", visible_aliases = ["node", "nodes", "en"])]
    ExtentNode {
        /// Optional node_id or host:port address (omit to list all nodes).
        target: Option<String>,
    },
    /// Describe a stream and its extents (by numeric stream_id or stream_name).
    #[command(visible_alias = "s")]
    Stream {
        /// Stream ID (integer) or stream name.
        stream: String,
        /// Maximum number of recent extents to return (0 = all).
        #[arg(long = "count", short = 'n', default_value_t = 0)]
        count: u32,
    },
    /// Describe a single extent of a stream.
    #[command(visible_alias = "ext")]
    Extent {
        /// Stream ID (integer) or stream name.
        stream: String,
        /// Numeric extent ID.
        extent_id: u32,
    },
    /// Describe a stream's persisted epoch-transition state machine rows and event timelines.
    #[command(name = "transitions", visible_aliases = ["transition", "tr"])]
    Transitions {
        /// Stream ID (integer) or stream name.
        stream: String,
        /// Maximum number of transition rows to return (newest epoch first).
        #[arg(long = "limit", short = 'n', default_value_t = 10)]
        limit: u32,
    },
}

#[derive(Debug, Args)]
struct IsolateArgs {
    /// Target ExtentNode (`<node_id_or_addr>` or `extent-node <node_id_or_addr>`).
    #[arg(required = true, num_args = 1..=2, value_name = "NODE_ID_OR_ADDR")]
    target: Vec<String>,

    /// Isolation mode: `planned` (skip under-quorum streams without fencing) or
    /// `panic` (seal under-quorum streams SealedOnly for S3 durability + peer flush offload).
    #[arg(
        long = "mode",
        short = 'm',
        value_enum,
        default_value_t = CliIsolateMode::Planned
    )]
    mode: CliIsolateMode,

    /// Wait until active extents == 0, all sealed S3 extents on this node are flushed,
    /// and the node is drain-safe before exiting.
    #[arg(long = "wait", short = 'w', default_value_t = false)]
    wait: bool,

    /// Maximum seconds to wait when `--wait` is set.
    #[arg(long = "timeout", default_value_t = 120)]
    timeout_secs: u64,

    /// Poll interval in milliseconds when `--wait` is set.
    #[arg(long = "poll-interval-ms", default_value_t = 500)]
    poll_interval_ms: u64,
}

#[derive(Debug, Args)]
struct UnisolateArgs {
    /// Target ExtentNode (`<node_id_or_addr>` or `extent-node <node_id_or_addr>`).
    #[arg(required = true, num_args = 1..=2, value_name = "NODE_ID_OR_ADDR")]
    target: Vec<String>,
}

fn parse_node_target(tokens: &[String]) -> Result<String, String> {
    match tokens {
        [only] => Ok(only.clone()),
        [kind, target]
            if matches!(kind.as_str(), "extent-node" | "node" | "en" | "extent_node") =>
        {
            Ok(target.clone())
        }
        _ => Err(format!(
            "expected `<node_id_or_addr>` or `extent-node <node_id_or_addr>`, got: {}",
            tokens.join(" ")
        )),
    }
}

async fn connect_sm(sm_addrs: &[String], timeout: Duration) -> Result<StreamClient, String> {
    let connect_timeout = timeout.min(Duration::from_secs(3));
    let mut last_err = None;
    for addr in sm_addrs {
        match StreamClient::connect_with_timeouts(addr, connect_timeout, timeout).await {
            Ok(client) => return Ok(client),
            Err(e) => last_err = Some(format!("{addr}: {e}")),
        }
    }
    Err(format!(
        "failed to connect to StreamManager ({}): {}",
        sm_addrs.join(", "),
        last_err.unwrap_or_else(|| "no addresses provided".to_string())
    ))
}

#[derive(Serialize)]
struct ReplicaJson {
    node_addr: String,
    role: &'static str,
    role_id: u8,
    is_alive: bool,
}

#[derive(Serialize)]
struct ExtentJson {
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
struct StreamDescribeJson {
    stream_id: u32,
    extents: Vec<ExtentJson>,
}

#[derive(Serialize)]
struct IsolateWaitJson {
    isolate: IsolateNodeResult,
    final_node: Option<NodeDetail>,
    drained: bool,
}

fn extent_state_str(state: ExtentState) -> &'static str {
    match state {
        ExtentState::Unspecified => "Unspecified",
        ExtentState::Mutable => "Mutable",
        ExtentState::Immutable => "Immutable",
        ExtentState::Flushed => "Flushed",
    }
}

fn to_extent_json(ext: &ExtentInfo) -> ExtentJson {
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

fn print_node_list_table(nodes: &[NodeDetail]) {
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

fn print_node_detail(n: &NodeDetail) {
    println!("Node ID:               {}", n.node_id);
    println!("Address:               {}", n.addr);
    println!("State:                 {}", n.state);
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

fn print_stream_table(stream_id: StreamId, extents: &[ExtentInfo]) {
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

fn print_transitions_table(stream_id: StreamId, transitions: &[EpochTransitionInfo]) {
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

fn print_extent_detail(stream_id: StreamId, ext: &ExtentInfo) {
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

fn print_isolate_result(res: &IsolateNodeResult) {
    println!("Node ID:                    {}", res.node_id);
    println!("Address:                    {}", res.addr);
    println!("State:                      {}", res.state);
    println!("Streams Sealed:             {}", res.streams_sealed);
    println!("Streams Sealed-Only:        {}", res.streams_sealed_only);
    println!("Streams Degraded:           {}", res.streams_degraded);
    println!("Streams Skipped:            {}", res.streams_skipped);
    println!("Streams Failed:             {}", res.streams_failed);
    println!(
        "Remaining Active Extents:   {}",
        res.remaining_active_extents
    );
    println!(
        "Unflushed Sealed S3:        {}",
        res.unflushed_sealed_s3_extents
    );
    println!(
        "At-Risk Sealed S3:          {}",
        res.at_risk_sealed_s3_extents
    );
    println!("Drain Safe:                 {}", res.drain_safe);
    if res.drain_safe && res.remaining_active_extents > 0 {
        println!(
            "Note:                       {} quorum-safe RF>=3 secondary extent(s) kept intact for 0-bump drain",
            res.remaining_active_extents
        );
    }
}

async fn resolve_stream_and_describe(
    client: &StreamClient,
    stream: &str,
    count: u32,
) -> Result<(StreamId, Vec<ExtentInfo>), StorageError> {
    if let Ok(id) = stream.parse::<u32>() {
        let extents = client.describe_stream(StreamId(id), count).await?;
        Ok((StreamId(id), extents))
    } else {
        client.describe_stream_by_name(stream, count).await
    }
}

fn is_node_fully_drained(node: &NodeDetail) -> bool {
    node.state == NodeState::Draining && node.active_primary_count == 0 && node.drain_safe
}

async fn run_binding_command(
    broker_addr: &str,
    timeout: Duration,
    output: OutputFormat,
    action: BindingAction,
) -> Result<(), String> {
    let addrs: Vec<String> = broker_addr
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if addrs.is_empty() {
        return Err("--broker-addr must not be empty".to_string());
    }
    let mut admin = KafkaAdminClient::connect_any(&addrs, timeout).await?;
    let topic = match action {
        BindingAction::List { topic } => topic,
        BindingAction::Add {
            topic,
            filters,
            partition_key,
        } => {
            admin
                .append_topic_bindings(&topic, &filters, partition_key.map(Into::into))
                .await?;
            topic
        }
        BindingAction::Remove { topic, filters } => {
            admin.remove_topic_bindings(&topic, &filters).await?;
            topic
        }
        BindingAction::Set {
            topic,
            filters,
            clear,
            partition_key,
        } => {
            admin
                .set_topic_bindings(&topic, &filters, clear, partition_key.map(Into::into))
                .await?;
            topic
        }
    };
    let view = admin.describe_topic_bindings(&topic).await?;
    match output {
        OutputFormat::Json => {
            println!(
                "{}",
                serde_json::to_string_pretty(&view).map_err(|e| e.to_string())?
            );
        }
        OutputFormat::Table => print!("{}", view.format_table()),
    }
    Ok(())
}

async fn run(cli: Cli) -> Result<(), String> {
    let timeout = Duration::from_millis(cli.timeout_ms.max(100));
    if let Commands::Binding { action } = cli.command {
        return run_binding_command(&cli.broker_addr, timeout, cli.output, action).await;
    }

    let sm_addrs: Vec<String> = cli
        .sm_addr
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if sm_addrs.is_empty() {
        return Err("--sm-addr must not be empty".to_string());
    }
    let client = connect_sm(&sm_addrs, timeout).await?;

    match cli.command {
        Commands::Describe { resource } => match resource {
            DescribeResource::ExtentNode { target } => {
                let nodes = client
                    .describe_node(target.as_deref())
                    .await
                    .map_err(|e| format!("describe extent-node failed: {e}"))?;
                match cli.output {
                    OutputFormat::Json => {
                        if target.is_some() && nodes.len() == 1 {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&nodes[0])
                                    .map_err(|e| e.to_string())?
                            );
                        } else {
                            println!(
                                "{}",
                                serde_json::to_string_pretty(&nodes).map_err(|e| e.to_string())?
                            );
                        }
                    }
                    OutputFormat::Table => {
                        if target.is_some() && nodes.len() == 1 {
                            print_node_detail(&nodes[0]);
                        } else {
                            print_node_list_table(&nodes);
                        }
                    }
                }
            }
            DescribeResource::Stream { stream, count } => {
                let (stream_id, extents) = resolve_stream_and_describe(&client, &stream, count)
                    .await
                    .map_err(|e| format!("describe stream '{stream}' failed: {e}"))?;
                match cli.output {
                    OutputFormat::Json => {
                        let out = StreamDescribeJson {
                            stream_id: stream_id.0,
                            extents: extents.iter().map(to_extent_json).collect(),
                        };
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                        );
                    }
                    OutputFormat::Table => print_stream_table(stream_id, &extents),
                }
            }
            DescribeResource::Transitions { stream, limit } => {
                let stream_id = if let Ok(id) = stream.parse::<u32>() {
                    StreamId(id)
                } else {
                    let (id, _) = client
                        .describe_stream_by_name(&stream, 1)
                        .await
                        .map_err(|e| format!("resolve stream '{stream}' failed: {e}"))?;
                    id
                };
                let transitions = client
                    .describe_transitions(stream_id, limit)
                    .await
                    .map_err(|e| format!("describe transitions failed: {e}"))?;
                match cli.output {
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&transitions).map_err(|e| e.to_string())?
                        );
                    }
                    OutputFormat::Table => print_transitions_table(stream_id, &transitions),
                }
            }
            DescribeResource::Extent { stream, extent_id } => {
                let stream_id = if let Ok(id) = stream.parse::<u32>() {
                    StreamId(id)
                } else {
                    let (id, _) = client
                        .describe_stream_by_name(&stream, 1)
                        .await
                        .map_err(|e| format!("resolve stream '{stream}' failed: {e}"))?;
                    id
                };
                let ext = client
                    .describe_extent(stream_id, ExtentId(extent_id))
                    .await
                    .map_err(|e| {
                        format!(
                            "describe extent stream={} extent={} failed: {e}",
                            stream_id.0, extent_id
                        )
                    })?;
                match cli.output {
                    OutputFormat::Json => {
                        let out = to_extent_json(&ext);
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                        );
                    }
                    OutputFormat::Table => print_extent_detail(stream_id, &ext),
                }
            }
        },
        Commands::Isolate(args) => {
            let target = parse_node_target(&args.target)?;
            let mode: IsolateMode = args.mode.into();
            let isolate_res = client
                .isolate_node_with_mode(&target, mode)
                .await
                .map_err(|e| format!("isolate extent-node '{target}' failed: {e}"))?;

            if !args.wait {
                match cli.output {
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&isolate_res).map_err(|e| e.to_string())?
                        );
                    }
                    OutputFormat::Table => print_isolate_result(&isolate_res),
                }
                return Ok(());
            }

            let deadline = Instant::now() + Duration::from_secs(args.timeout_secs);
            let poll_interval = Duration::from_millis(args.poll_interval_ms.max(50));
            let mut active_client = client;
            let mut final_node: Option<NodeDetail> = None;
            let mut drained = false;
            let mut abort_reason: Option<String> = None;

            loop {
                let poll = match active_client
                    .describe_node(Some(&isolate_res.node_id))
                    .await
                {
                    Ok(nodes) => Ok(nodes),
                    Err(_) => match connect_sm(&sm_addrs, timeout).await {
                        Ok(new_client) => {
                            active_client = new_client;
                            active_client
                                .describe_node(Some(&isolate_res.node_id))
                                .await
                                .map_err(|e| e.to_string())
                        }
                        Err(e) => Err(e),
                    },
                };

                if let Ok(mut nodes) = poll
                    && let Some(node) = nodes.pop()
                {
                    if node.state == NodeState::Dead {
                        abort_reason = Some(format!(
                            "node '{}' transitioned to Dead before drain completed (at_risk_sealed_s3={})",
                            node.node_id, node.at_risk_immutable_s3_count
                        ));
                        final_node = Some(node);
                        break;
                    }
                    if node.state == NodeState::Alive {
                        abort_reason = Some(format!(
                            "node '{}' returned to Alive (unisolated or restarted) before drain completed",
                            node.node_id
                        ));
                        final_node = Some(node);
                        break;
                    }
                    let done = is_node_fully_drained(&node);
                    if !done {
                        eprintln!(
                            "waiting for {} ({}): state={} active_primaries={} active_secondaries={} unflushed_sealed_s3={} at_risk={} drain_safe={}",
                            node.node_id,
                            node.addr,
                            node.state,
                            node.active_primary_count,
                            node.active_secondary_count,
                            node.unflushed_immutable_s3_count,
                            node.at_risk_immutable_s3_count,
                            node.drain_safe
                        );
                        // Re-issue `isolate_node_with_mode` on dense nodes (>1 SM
                        // pass) whenever blocking active extents remain (Primaries,
                        // evacuable Secondaries when a spare node exists, or
                        // under-quorum streams in `Panic` mode).
                        if node.active_primary_count > 0
                            || (node.active_secondary_count > 0 && !node.drain_safe)
                        {
                            let _ = active_client
                                .isolate_node_with_mode(&isolate_res.node_id, mode)
                                .await;
                        }
                    }
                    final_node = Some(node);
                    if done {
                        drained = true;
                        break;
                    }
                }

                if Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(poll_interval).await;
            }

            match cli.output {
                OutputFormat::Json => {
                    let out = IsolateWaitJson {
                        isolate: isolate_res,
                        final_node,
                        drained,
                    };
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                    );
                }
                OutputFormat::Table => {
                    print_isolate_result(&isolate_res);
                    if let Some(ref node) = final_node {
                        println!();
                        println!("Final Node Status:");
                        print_node_detail(node);
                    }
                }
            }

            if !drained {
                return Err(abort_reason.unwrap_or_else(|| {
                    format!(
                        "timed out after {}s waiting for node '{}' to finish draining",
                        args.timeout_secs, target
                    )
                }));
            }
        }
        Commands::Unisolate(args) => {
            let target = parse_node_target(&args.target)?;
            let node = client
                .unisolate_node(&target)
                .await
                .map_err(|e| format!("unisolate extent-node '{target}' failed: {e}"))?;
            match cli.output {
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&node).map_err(|e| e.to_string())?
                    );
                }
                OutputFormat::Table => print_node_detail(&node),
            }
        }
        Commands::Binding { .. } => unreachable!("handled before connecting to StreamManager"),
    }

    Ok(())
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = run(cli).await {
        eprintln!("Error: {err}");
        std::process::exit(1);
    }
}

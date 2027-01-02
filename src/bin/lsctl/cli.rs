//! Clap definitions for the lsctl command-line interface.

use broker_core::routing::MqttPartitionStrategy;
use clap::{Args, Parser, Subcommand, ValueEnum};
use clap_complete::Shell;
use common::types::IsolateMode;

use super::partition;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum OutputFormat {
    Table,
    Json,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum CliIsolateMode {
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

  # Inspect or force-seal streams that lost Primary + Secondary quorum
  lsctl repair stream my-stream --dry-run
  lsctl repair stream my-stream --accept-data-loss
  lsctl repair stream --all --dry-run

  # Inspect or manually fail over KV Partition Layer ranges
  lsctl --pm-addr 127.0.0.1:7901 partition status
  lsctl partition failover 1 --target 2 --mode external \\
    --wal-evidence \"old PS-1 isolated\" --manifest-evidence \"old PS-1 stopped\" --wait

  # Use LS_SM_ADDR (comma-separated for HA failover) with JSON output
  LS_SM_ADDR=10.0.0.1:9800,10.0.0.2:9800 lsctl -o json describe node"
)]
pub(crate) struct Cli {
    /// StreamManager TCP address(es), comma-separated for failover.
    #[arg(
        short = 's',
        long = "sm-addr",
        env = "LS_SM_ADDR",
        default_value = "127.0.0.1:9800",
        global = true
    )]
    pub(crate) sm_addr: String,

    /// PartitionManager lifecycle TCP address(es) for `partition` commands, comma-separated for failover.
    #[arg(
        short = 'p',
        long = "pm-addr",
        env = "LS_PM_ADDR",
        default_value = "127.0.0.1:7901",
        global = true
    )]
    pub(crate) pm_addr: String,

    /// broker Kafka TCP address(es) for `binding` commands, comma-separated for failover.
    #[arg(
        short = 'b',
        long = "broker-addr",
        env = "LS_BROKER_ADDR",
        default_value = "127.0.0.1:9092",
        global = true
    )]
    pub(crate) broker_addr: String,

    /// Per-RPC timeout in milliseconds.
    #[arg(long = "timeout-ms", default_value_t = 10_000, global = true)]
    pub(crate) timeout_ms: u64,

    /// Output format (table or json).
    #[arg(
        short = 'o',
        long = "output",
        value_enum,
        default_value_t = OutputFormat::Table,
        global = true
    )]
    pub(crate) output: OutputFormat,

    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Commands {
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
    /// Inspect or force-seal stream(s) stuck without Primary or Secondary seal quorum.
    #[command(after_help = "\
EXAMPLES:
  # Side-effect-free inspection of one stream or all stuck streams
  lsctl repair stream my-stream --dry-run
  lsctl repair stream --all --dry-run

  # Force-seal a stuck stream onto surviving nodes (accepting potential data loss)
  lsctl repair stream my-stream --accept-data-loss
  lsctl repair stream --all --accept-data-loss")]
    Repair {
        #[command(subcommand)]
        resource: RepairResource,
    },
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
    /// Inspect and manually fail over / manage KV Partition Layer ranges via Partition Manager.
    #[command(
        visible_alias = "part",
        after_help = "\
EXAMPLES:
  lsctl --pm-addr 127.0.0.1:7901 partition status
  lsctl partition move 1 --target 2 --wait
  lsctl partition failover 1 --target 2 --mode external \\
    --wal-evidence \"old PS-1 stopped\" --manifest-evidence \"old PS-1 isolated\" --wait
  lsctl partition failover 1 --target 2 --mode auto --wait
  lsctl partition confirm-isolation 1 --wal-evidence \"...\" --manifest-evidence \"...\" --wait
  lsctl partition retarget 1 --target 3 --wait
  lsctl partition set-managed 1 true
  lsctl partition register-server 4 10.0.0.14:7980"
    )]
    Partition {
        #[command(subcommand)]
        action: partition::PartitionAction,
    },
    /// Generate shell completion scripts for lsctl.
    #[command(
        visible_alias = "completion",
        after_help = "\
EXAMPLES:
  # Bash
  source <(lsctl completions bash)

  # Zsh (write to a directory in $fpath)
  lsctl completions zsh > ~/.zfunc/_lsctl

  # Fish
  lsctl completions fish > ~/.config/fish/completions/lsctl.fish"
    )]
    Completions {
        /// Shell to generate completions for (bash, zsh, fish, elvish, powershell).
        shell: Shell,
    },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum CliPartitionKey {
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
pub(crate) enum BindingAction {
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
pub(crate) enum DescribeResource {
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
pub(crate) struct IsolateArgs {
    /// Target ExtentNode (`<node_id_or_addr>` or `extent-node <node_id_or_addr>`).
    #[arg(required = true, num_args = 1..=2, value_name = "NODE_ID_OR_ADDR")]
    pub(crate) target: Vec<String>,

    /// Isolation mode: `planned` (skip under-quorum streams without fencing) or
    /// `panic` (seal under-quorum streams SealedOnly for S3 durability + peer flush offload).
    #[arg(
        long = "mode",
        short = 'm',
        value_enum,
        default_value_t = CliIsolateMode::Planned
    )]
    pub(crate) mode: CliIsolateMode,

    /// Wait until active extents == 0, all sealed S3 extents on this node are flushed,
    /// and the node is drain-safe before exiting.
    #[arg(long = "wait", short = 'w', default_value_t = false)]
    pub(crate) wait: bool,

    /// Maximum seconds to wait when `--wait` is set.
    #[arg(long = "timeout", default_value_t = 120)]
    pub(crate) timeout_secs: u64,

    /// Poll interval in milliseconds when `--wait` is set.
    #[arg(long = "poll-interval-ms", default_value_t = 500)]
    pub(crate) poll_interval_ms: u64,
}

#[derive(Debug, Args)]
pub(crate) struct UnisolateArgs {
    /// Target ExtentNode (`<node_id_or_addr>` or `extent-node <node_id_or_addr>`).
    #[arg(required = true, num_args = 1..=2, value_name = "NODE_ID_OR_ADDR")]
    pub(crate) target: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub(crate) enum RepairResource {
    /// Inspect or force-seal one stream (by ID or name) or all stuck streams (`--all`).
    #[command(visible_alias = "s")]
    Stream(RepairStreamArgs),
}

#[derive(Debug, Args)]
pub(crate) struct RepairStreamArgs {
    /// Stream ID (integer) or stream name (omit when using `--all`).
    pub(crate) stream: Option<String>,

    /// Target all stuck streams lacking both an alive Primary and Secondary seal quorum.
    #[arg(long = "all", default_value_t = false)]
    pub(crate) all: bool,

    /// Inspect stuck status and durable floor without fencing or mutating metadata.
    #[arg(long = "dry-run", default_value_t = false)]
    pub(crate) dry_run: bool,

    /// Acknowledge potential loss of un-flushed records if seal quorum is unavailable.
    #[arg(long = "accept-data-loss", default_value_t = false)]
    pub(crate) accept_data_loss: bool,
}

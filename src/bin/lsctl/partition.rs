//! `lsctl partition` subcommands for inspecting Partition Manager state and executing
//! manual PS failover / recovery when automatic failover criteria are not met.

use std::time::{Duration, Instant};

use clap::{Args, Subcommand, ValueEnum};
use partition_api::PartitionId;
use partition_api::control::{
    Change, Command, ControlView, Exclusion, PmControlRequest, PmReply, PmRequest, Rejection,
    Server, TransferKind,
};
use partition_api::fb_codec::pm as pm_codec;
use partition_api::rpc::now_ms;
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

use super::cli::OutputFormat;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub(crate) enum CliFailoverMode {
    /// Operator-verified external isolation (`BeginMove` + `ConfirmIsolation`).
    /// Works for legacy generations (`managed_failover = false`) and hard-blocked ranges.
    External,
    /// Pre-open two-store fencing (`BeginFailover` + serving-grant wait + `GrantFencing`).
    /// Requires `managed_failover = true`.
    Auto,
}

#[derive(Debug, Subcommand)]
pub(crate) enum PartitionAction {
    /// Inspect PM cluster term, revision, registered PS hosts, routes, pending loads, and transfers.
    #[command(visible_aliases = ["describe", "ls"])]
    Status,
    /// Manually fail over a partition to a target PS to restore KV service.
    #[command(after_help = "\
EXAMPLES:
  # Restore a legacy or blocked range after verifying old PS isolation
  lsctl partition failover 1 --target 2 --mode external \\
    --wal-evidence \"old PS-1 power-cycled and isolated\" \\
    --manifest-evidence \"old PS-1 stopped; exclusive S3 prefix\" --wait

  # Manually trigger pre-open two-store fencing on a managed generation
  lsctl partition failover 1 --target 2 --mode auto --wait")]
    Failover(FailoverArgs),
    /// Initiate a planned whole-range move (`BeginMove`) to a healthy target PS.
    Move(MoveArgs),
    /// Submit operator `ConfirmIsolation` for an already-withdrawn transfer.
    ConfirmIsolation(ConfirmIsolationArgs),
    /// Retarget an unclaimed provisional assignment (`Pending` with no session) to a new PS.
    Retarget(RetargetArgs),
    /// Enroll or unenroll a partition generation for automatic failover (`managed_failover`).
    SetManaged {
        /// Partition ID to update.
        partition_id: u64,
        /// Enable (`true`) or disable (`false`) automatic failover for this generation.
        #[arg(action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Register a new or replacement Partition Server incarnation in PM.
    RegisterServer {
        /// Unique non-zero Partition Server ID.
        server_id: u64,
        /// Reachable PS TCP endpoint (`host:port`).
        endpoint: String,
        /// Optional incarnation UUID (defaults to a fresh random UUIDv4).
        #[arg(long = "incarnation")]
        incarnation: Option<Uuid>,
    },
}

#[derive(Debug, Args)]
pub(crate) struct FailoverArgs {
    /// Partition ID to fail over.
    partition_id: u64,
    /// Target registered Partition Server ID.
    #[arg(long = "target")]
    target: u64,
    /// Failover mode (`external` for operator `ConfirmIsolation`, `auto` for `BeginFailover` + `GrantFencing`).
    #[arg(long = "mode", value_enum, default_value_t = CliFailoverMode::External)]
    mode: CliFailoverMode,
    /// Proof that the old PS WAL writer is isolated (required for `--mode external`).
    #[arg(long = "wal-evidence", default_value = "")]
    wal_evidence: String,
    /// Proof that the old PS object-store manifest writer/compactor is isolated (required for `--mode external`).
    #[arg(long = "manifest-evidence", default_value = "")]
    manifest_evidence: String,
    /// Wait after route withdrawal before `GrantFencing` in `--mode auto` (ms; default 6000 = 5s GRANT + 1s margin).
    #[arg(long = "grant-wait-ms", default_value_t = 6_000)]
    grant_wait_ms: u64,
    /// Block until the partition route is live on `--target` at the new epoch.
    #[arg(long = "wait", default_value_t = false)]
    wait: bool,
    /// Maximum seconds to wait when `--wait` is set.
    #[arg(long = "timeout", default_value_t = 60)]
    timeout_secs: u64,
}

#[derive(Debug, Args)]
pub(crate) struct MoveArgs {
    /// Partition ID to move.
    partition_id: u64,
    /// Target registered Partition Server ID.
    #[arg(long = "target")]
    target: u64,
    /// Block until the partition route is live on `--target` at the new epoch.
    #[arg(long = "wait", default_value_t = false)]
    wait: bool,
    /// Maximum seconds to wait when `--wait` is set.
    #[arg(long = "timeout", default_value_t = 60)]
    timeout_secs: u64,
}

#[derive(Debug, Args)]
pub(crate) struct ConfirmIsolationArgs {
    /// Partition ID whose active transfer awaits external isolation confirmation.
    partition_id: u64,
    /// Proof that the old PS WAL writer is isolated.
    #[arg(long = "wal-evidence")]
    wal_evidence: String,
    /// Proof that the old PS object-store manifest writer/compactor is isolated.
    #[arg(long = "manifest-evidence")]
    manifest_evidence: String,
    /// Optional transfer operation UUID (auto-resolved from active transfer when omitted).
    #[arg(long = "operation")]
    operation: Option<Uuid>,
    /// Optional source epoch (auto-resolved from active transfer when omitted).
    #[arg(long = "source-epoch")]
    source_epoch: Option<u64>,
    /// Block until the transfer target publishes a live route.
    #[arg(long = "wait", default_value_t = false)]
    wait: bool,
    /// Maximum seconds to wait when `--wait` is set.
    #[arg(long = "timeout", default_value_t = 60)]
    timeout_secs: u64,
}

#[derive(Debug, Args)]
pub(crate) struct RetargetArgs {
    /// Partition ID with an unclaimed `Pending` assignment.
    partition_id: u64,
    /// Replacement registered Partition Server ID.
    #[arg(long = "target")]
    target: u64,
    /// Block until the partition route is live on `--target`.
    #[arg(long = "wait", default_value_t = false)]
    wait: bool,
    /// Maximum seconds to wait when `--wait` is set.
    #[arg(long = "timeout", default_value_t = 60)]
    timeout_secs: u64,
}

#[derive(Serialize)]
struct ActionResultJson {
    action: &'static str,
    partition_id: u64,
    revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_server_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target_epoch: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation: Option<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    waited_ready: Option<bool>,
}

#[derive(Serialize)]
struct RegisterServerResultJson {
    action: &'static str,
    server_id: u64,
    incarnation: Uuid,
    endpoint: String,
    revision: u64,
}

struct PmAdminClient {
    endpoints: Vec<String>,
    timeout: Duration,
}

impl PmAdminClient {
    fn new(pm_addr_csv: &str, timeout: Duration) -> Result<Self, String> {
        let endpoints: Vec<String> = pm_addr_csv
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        if endpoints.is_empty() {
            return Err("--pm-addr must not be empty".to_string());
        }
        Ok(Self { endpoints, timeout })
    }

    async fn call(&self, request: PmRequest) -> Result<PmReply, String> {
        let mut last_err = None;
        for addr in &self.endpoints {
            let now = now_ms().map_err(|e| e.to_string())?;
            let deadline_ms = now.saturating_add(self.timeout.as_millis() as u64);
            let frame = pm_codec::encode_control_request(&PmControlRequest {
                deadline_ms: Some(deadline_ms),
                request: request.clone(),
            });
            let exchange = async {
                let mut io = TcpStream::connect(addr)
                    .await
                    .map_err(|e| format!("connect PM {addr}: {e}"))?;
                let _ = io.set_nodelay(true);
                io.write_u32(frame.len() as u32)
                    .await
                    .map_err(|e| format!("write PM {addr} len: {e}"))?;
                io.write_all(&frame)
                    .await
                    .map_err(|e| format!("write PM {addr} frame: {e}"))?;
                let len = io
                    .read_u32()
                    .await
                    .map_err(|e| format!("read PM {addr} reply len: {e}"))?
                    as usize;
                if len == 0 || len > 4 * 1024 * 1024 {
                    return Err(format!("invalid PM reply size {len} from {addr}"));
                }
                let mut buf = vec![0u8; len];
                io.read_exact(&mut buf)
                    .await
                    .map_err(|e| format!("read PM {addr} reply body: {e}"))?;
                pm_codec::decode_control_reply(&buf)
                    .map_err(|e| format!("decode PM {addr} reply: {e}"))
            };
            match tokio::time::timeout(self.timeout, exchange).await {
                Ok(Ok(PmReply::Unavailable)) => {
                    last_err = Some(format!("PM {addr} returned Unavailable (no leader?)"));
                }
                Ok(Ok(reply)) => return Ok(reply),
                Ok(Err(e)) => last_err = Some(e),
                Err(_) => last_err = Some(format!("PM {addr} RPC timed out")),
            }
        }
        Err(last_err.unwrap_or_else(|| "all PM endpoints unreachable".to_string()))
    }

    async fn view(&self) -> Result<ControlView, String> {
        match self.call(PmRequest::View).await? {
            PmReply::View(v) => Ok(v),
            other => Err(format!("unexpected PM reply for View: {other:?}")),
        }
    }

    async fn execute_once(
        &self,
        view: &ControlView,
        request: Uuid,
        change: Change,
    ) -> Result<u64, String> {
        let cmd = Command {
            term: view.term,
            request,
            expected_revision: view.catalog.map.revision,
            change,
        };
        match self.call(PmRequest::Execute(cmd)).await? {
            PmReply::Outcome(Ok(rev)) => Ok(rev),
            PmReply::Outcome(Err(rej)) => Err(format!("PM rejected command: {rej:?}")),
            other => Err(format!("unexpected PM reply for Execute: {other:?}")),
        }
    }

    async fn execute_change(&self, change: Change) -> Result<(Uuid, u64), String> {
        let mut req_id = Uuid::new_v4();
        let mut prev_rev = None;
        for _ in 0..8 {
            let view = self.view().await?;
            if prev_rev.is_some_and(|r| r != view.catalog.map.revision) {
                req_id = Uuid::new_v4();
            }
            prev_rev = Some(view.catalog.map.revision);
            let cmd = Command {
                term: view.term,
                request: req_id,
                expected_revision: view.catalog.map.revision,
                change: change.clone(),
            };
            match self.call(PmRequest::Execute(cmd)).await {
                Ok(PmReply::Outcome(Ok(rev))) => return Ok((req_id, rev)),
                Ok(PmReply::Outcome(Err(Rejection::StaleTerm | Rejection::StaleRevision))) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Ok(PmReply::Outcome(Err(rej))) => {
                    return Err(format!("PM rejected command: {rej:?}"));
                }
                Ok(other) => return Err(format!("unexpected PM reply: {other:?}")),
                Err(e) => return Err(e),
            }
        }
        Err("PM command failed after retries due to concurrent revision/term changes".to_string())
    }

    async fn wait_route_ready(
        &self,
        pid: u64,
        expected_server: u64,
        min_epoch: u64,
        timeout_secs: u64,
    ) -> Result<(u64, u64), String> {
        let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
        loop {
            let view = self.view().await?;
            if let Some(route) = view.catalog.map.routes.get(&pid)
                && route.server_id == expected_server
                && route.epoch >= min_epoch
            {
                return Ok((route.epoch, view.catalog.map.revision));
            }
            if Instant::now() >= deadline {
                let pending = view.catalog.pending.get(&pid);
                let transfer = view.catalog.transfers.get(&pid);
                return Err(format!(
                    "timed out waiting {timeout_secs}s for partition {pid} to become Ready on server {expected_server} (epoch >= {min_epoch}); pending={pending:?}, transfer={transfer:?}"
                ));
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }
}

fn resolve_target_server(view: &ControlView, target_id: u64) -> Result<&Server, String> {
    view.catalog
        .map
        .servers
        .get(&target_id)
        .ok_or_else(|| format!("target server {target_id} is not registered in PM"))
}

fn resolve_source_epoch(view: &ControlView, pid: u64) -> Result<u64, String> {
    if let Some(route) = view.catalog.map.routes.get(&pid) {
        return Ok(route.epoch);
    }
    if let Some(pending) = view.catalog.pending.get(&pid) {
        if pending.session.is_none() {
            return Err(format!(
                "partition {pid} has an unclaimed pending assignment on server {}; use `lsctl partition retarget` instead",
                pending.assignment.server_id
            ));
        }
        return Ok(pending.assignment.epoch);
    }
    Err(format!(
        "partition {pid} has neither an active route nor a claimed pending assignment"
    ))
}

#[optimize(size)]
fn print_status_table(view: &ControlView) {
    let cat = &view.catalog;
    println!(
        "Partition Manager: term={}  revision={}  servers={}  tables={}",
        view.term,
        cat.map.revision,
        cat.map.servers.len(),
        cat.map.tables.len()
    );
    println!();
    println!("REGISTERED PARTITION SERVERS:");
    println!("{:<10} {:<38} ENDPOINT", "SERVER_ID", "INCARNATION");
    for s in cat.map.servers.values() {
        println!("{:<10} {:<38} {}", s.id, s.incarnation, s.endpoint);
    }
    println!();
    println!("PARTITIONS:");
    println!(
        "{:<8} {:<6} {:<8} {:<6} {:<8} {:<16} {:<24} TRANSFER",
        "PART_ID", "TABLE", "MANAGED", "TOKEN", "FLOOR", "ROUTE", "PENDING"
    );
    for specs in cat.map.tables.values() {
        for spec in specs {
            let pid = spec.range.id.0;
            let token = cat.writer_tokens.get(&pid).copied().unwrap_or(0);
            let floor = cat.recovery_floors.get(&pid).copied().unwrap_or(0);
            let route_str = cat
                .map
                .routes
                .get(&pid)
                .map(|r| format!("s{}@ep{}", r.server_id, r.epoch))
                .unwrap_or_else(|| "-".into());
            let pending_str = cat
                .pending
                .get(&pid)
                .map(|p| {
                    let claim = if p.session.is_some() {
                        "claimed"
                    } else {
                        "unclaimed"
                    };
                    let mode = if p.fencing { ",fence" } else { "" };
                    format!(
                        "s{}@ep{}({claim}{mode})",
                        p.assignment.server_id, p.assignment.epoch
                    )
                })
                .unwrap_or_else(|| "-".into());
            let transfer_str = cat
                .transfers
                .get(&pid)
                .map(|t| {
                    let kind = match t.kind {
                        TransferKind::Planned => "planned",
                        TransferKind::Failover => "failover",
                    };
                    let excl = match &t.exclusion {
                        None => "await-excl",
                        Some(Exclusion::Drained { .. }) => "drained",
                        Some(Exclusion::External { .. }) => "external",
                        Some(Exclusion::AutoFencing { .. }) => "auto-fence",
                    };
                    let done = if t.recovery.is_some() { ",done" } else { "" };
                    format!(
                        "{kind}:s{}->s{}({excl}{done}) op={}",
                        t.source.server_id, t.target.server_id, t.operation
                    )
                })
                .unwrap_or_else(|| "-".into());
            println!(
                "{:<8} {:<6} {:<8} {:<6} {:<8} {:<16} {:<24} {}",
                pid,
                spec.range.table.0,
                spec.managed_failover,
                token,
                floor,
                route_str,
                pending_str,
                transfer_str
            );
        }
    }
}

fn emit_result(output: OutputFormat, result: &ActionResultJson) -> Result<(), String> {
    match output {
        OutputFormat::Json => {
            println!(
                "{}",
                serde_json::to_string_pretty(result).map_err(|e| e.to_string())?
            );
        }
        OutputFormat::Table => {
            println!(
                "{}: partition={} revision={} target={:?} epoch={:?} op={:?} ready={:?}",
                result.action,
                result.partition_id,
                result.revision,
                result.target_server_id,
                result.target_epoch,
                result.operation,
                result.waited_ready,
            );
        }
    }
    Ok(())
}

pub(crate) async fn run_partition_command(
    pm_addr: &str,
    timeout: Duration,
    output: OutputFormat,
    action: PartitionAction,
) -> Result<(), String> {
    let pm = PmAdminClient::new(pm_addr, timeout)?;
    match action {
        PartitionAction::Status => {
            let view = pm.view().await?;
            match output {
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&view).map_err(|e| e.to_string())?
                    );
                }
                OutputFormat::Table => print_status_table(&view),
            }
            Ok(())
        }
        PartitionAction::RegisterServer {
            server_id,
            endpoint,
            incarnation,
        } => {
            let inc = incarnation.unwrap_or_else(Uuid::new_v4);
            let (_, rev) = pm
                .execute_change(Change::Register(Server {
                    id: server_id,
                    incarnation: inc,
                    endpoint: endpoint.clone(),
                }))
                .await?;
            let out = RegisterServerResultJson {
                action: "register-server",
                server_id,
                incarnation: inc,
                endpoint,
                revision: rev,
            };
            match output {
                OutputFormat::Json => {
                    println!(
                        "{}",
                        serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?
                    );
                }
                OutputFormat::Table => {
                    println!(
                        "registered server={} incarnation={} endpoint={} (revision={})",
                        out.server_id, out.incarnation, out.endpoint, out.revision
                    );
                }
            }
            Ok(())
        }
        PartitionAction::SetManaged {
            partition_id,
            enabled,
        } => {
            let (op, rev) = pm
                .execute_change(Change::SetManagedFailover {
                    partition: PartitionId(partition_id),
                    enabled,
                })
                .await?;
            emit_result(
                output,
                &ActionResultJson {
                    action: "set-managed",
                    partition_id,
                    revision: rev,
                    target_server_id: None,
                    target_epoch: None,
                    operation: Some(op),
                    waited_ready: None,
                },
            )
        }
        PartitionAction::Move(args) => {
            let view = pm.view().await?;
            let target = resolve_target_server(&view, args.target)?.clone();
            let expected_epoch = resolve_source_epoch(&view, args.partition_id)?;
            let op = Uuid::new_v4();
            let mut rev = pm
                .execute_once(
                    &view,
                    op,
                    Change::BeginMove {
                        partition: PartitionId(args.partition_id),
                        expected_epoch,
                        target: target.id,
                        incarnation: target.incarnation,
                    },
                )
                .await?;
            let target_epoch = expected_epoch + 1;
            let waited_ready = if args.wait {
                let (_, ready_rev) = pm
                    .wait_route_ready(
                        args.partition_id,
                        target.id,
                        target_epoch,
                        args.timeout_secs,
                    )
                    .await?;
                rev = ready_rev;
                Some(true)
            } else {
                None
            };
            emit_result(
                output,
                &ActionResultJson {
                    action: "move",
                    partition_id: args.partition_id,
                    revision: rev,
                    target_server_id: Some(target.id),
                    target_epoch: Some(target_epoch),
                    operation: Some(op),
                    waited_ready,
                },
            )
        }
        PartitionAction::ConfirmIsolation(args) => {
            if args.wal_evidence.trim().is_empty() || args.manifest_evidence.trim().is_empty() {
                return Err(
                    "--wal-evidence and --manifest-evidence must both be non-empty".to_string(),
                );
            }
            let view = pm.view().await?;
            let transfer = view
                .catalog
                .transfers
                .get(&args.partition_id)
                .ok_or_else(|| format!("no active transfer for partition {}", args.partition_id))?;
            if transfer.exclusion.is_some() {
                return Err(format!(
                    "partition {} transfer {} already has exclusion {:?}",
                    args.partition_id, transfer.operation, transfer.exclusion
                ));
            }
            let operation = args.operation.unwrap_or(transfer.operation);
            let source_epoch = args.source_epoch.unwrap_or(transfer.source.epoch);
            let target_id = transfer.target.server_id;
            let target_epoch = transfer.target.epoch;
            let (_, mut rev) = pm
                .execute_change(Change::ConfirmIsolation {
                    partition: PartitionId(args.partition_id),
                    operation,
                    source_epoch,
                    wal_evidence: args.wal_evidence,
                    manifest_evidence: args.manifest_evidence,
                })
                .await?;
            let waited_ready = if args.wait {
                let (_, ready_rev) = pm
                    .wait_route_ready(
                        args.partition_id,
                        target_id,
                        target_epoch,
                        args.timeout_secs,
                    )
                    .await?;
                rev = ready_rev;
                Some(true)
            } else {
                None
            };
            emit_result(
                output,
                &ActionResultJson {
                    action: "confirm-isolation",
                    partition_id: args.partition_id,
                    revision: rev,
                    target_server_id: Some(target_id),
                    target_epoch: Some(target_epoch),
                    operation: Some(operation),
                    waited_ready,
                },
            )
        }
        PartitionAction::Retarget(args) => {
            let view = pm.view().await?;
            let target = resolve_target_server(&view, args.target)?.clone();
            let pending = view
                .catalog
                .pending
                .get(&args.partition_id)
                .ok_or_else(|| {
                    format!("no pending assignment for partition {}", args.partition_id)
                })?;
            if pending.session.is_some() {
                return Err(format!(
                    "partition {} pending assignment is already claimed by server {}; use `lsctl partition failover` instead",
                    args.partition_id, pending.assignment.server_id
                ));
            }
            let expected_target = pending.assignment.server_id;
            let target_epoch = pending.assignment.epoch;
            let (op, mut rev) = pm
                .execute_change(Change::RetargetPending {
                    partition: PartitionId(args.partition_id),
                    operation: pending.operation,
                    expected_target,
                    new_target: target.id,
                    new_incarnation: target.incarnation,
                })
                .await?;
            let waited_ready = if args.wait {
                let (_, ready_rev) = pm
                    .wait_route_ready(
                        args.partition_id,
                        target.id,
                        target_epoch,
                        args.timeout_secs,
                    )
                    .await?;
                rev = ready_rev;
                Some(true)
            } else {
                None
            };
            emit_result(
                output,
                &ActionResultJson {
                    action: "retarget",
                    partition_id: args.partition_id,
                    revision: rev,
                    target_server_id: Some(target.id),
                    target_epoch: Some(target_epoch),
                    operation: Some(op),
                    waited_ready,
                },
            )
        }
        PartitionAction::Failover(args) => {
            let pid = args.partition_id;
            match args.mode {
                CliFailoverMode::External => {
                    if args.wal_evidence.trim().is_empty()
                        || args.manifest_evidence.trim().is_empty()
                    {
                        return Err(
                            "`failover --mode external` requires non-empty `--wal-evidence` and `--manifest-evidence`"
                                .to_string(),
                        );
                    }
                    let view = pm.view().await?;
                    let target = resolve_target_server(&view, args.target)?.clone();

                    // Step 1: Resume an existing un-excluded transfer to `target`, or withdraw
                    // the current route/claimed pending via `BeginMove`.
                    let (op, source_epoch, target_epoch) = if let Some(t) = view
                        .catalog
                        .transfers
                        .get(&pid)
                        .filter(|t| t.recovery.is_none() && t.exclusion.is_none())
                    {
                        if t.target.server_id != target.id {
                            return Err(format!(
                                "partition {pid} already has an active un-excluded transfer targeting server {} (requested {})",
                                t.target.server_id, target.id
                            ));
                        }
                        (t.operation, t.source.epoch, t.target.epoch)
                    } else {
                        let source_epoch = resolve_source_epoch(&view, pid)?;
                        let move_op = Uuid::new_v4();
                        let _ = pm
                            .execute_once(
                                &view,
                                move_op,
                                Change::BeginMove {
                                    partition: PartitionId(pid),
                                    expected_epoch: source_epoch,
                                    target: target.id,
                                    incarnation: target.incarnation,
                                },
                            )
                            .await?;
                        (move_op, source_epoch, source_epoch + 1)
                    };

                    // Step 2: Record operator external isolation confirmation.
                    let (_, mut rev) = pm
                        .execute_change(Change::ConfirmIsolation {
                            partition: PartitionId(pid),
                            operation: op,
                            source_epoch,
                            wal_evidence: args.wal_evidence,
                            manifest_evidence: args.manifest_evidence,
                        })
                        .await?;

                    // Step 3: Optionally wait until target PS publishes live route.
                    let waited_ready = if args.wait {
                        let (_, ready_rev) = pm
                            .wait_route_ready(pid, target.id, target_epoch, args.timeout_secs)
                            .await?;
                        rev = ready_rev;
                        Some(true)
                    } else {
                        None
                    };
                    emit_result(
                        output,
                        &ActionResultJson {
                            action: "failover-external",
                            partition_id: pid,
                            revision: rev,
                            target_server_id: Some(target.id),
                            target_epoch: Some(target_epoch),
                            operation: Some(op),
                            waited_ready,
                        },
                    )
                }
                CliFailoverMode::Auto => {
                    let view = pm.view().await?;
                    let target = resolve_target_server(&view, args.target)?.clone();
                    let managed = view
                        .catalog
                        .map
                        .tables
                        .values()
                        .flatten()
                        .find(|s| s.range.id.0 == pid)
                        .ok_or_else(|| format!("unknown partition {pid}"))?
                        .managed_failover;
                    if !managed {
                        return Err(format!(
                            "partition {pid} has managed_failover=false; use `--mode external` with isolation evidence or enroll offline via `lsctl partition set-managed {pid} true`"
                        ));
                    }

                    // Step 1: Withdraw route via `BeginFailover` (or resume un-excluded transfer).
                    let (op, source_epoch, target_epoch) = if let Some(t) = view
                        .catalog
                        .transfers
                        .get(&pid)
                        .filter(|t| t.recovery.is_none() && t.exclusion.is_none())
                    {
                        if t.target.server_id != target.id {
                            return Err(format!(
                                "partition {pid} already has an active un-excluded transfer targeting server {} (requested {})",
                                t.target.server_id, target.id
                            ));
                        }
                        (t.operation, t.source.epoch, t.target.epoch)
                    } else {
                        let source_epoch = resolve_source_epoch(&view, pid)?;
                        let failover_op = Uuid::new_v4();
                        let _ = pm
                            .execute_once(
                                &view,
                                failover_op,
                                Change::BeginFailover {
                                    partition: PartitionId(pid),
                                    expected_epoch: source_epoch,
                                    target: target.id,
                                    incarnation: target.incarnation,
                                },
                            )
                            .await?;
                        (failover_op, source_epoch, source_epoch + 1)
                    };

                    // Step 2: Wait full serving-grant + clock-drift margin before GrantFencing.
                    if args.grant_wait_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(args.grant_wait_ms)).await;
                    }
                    let (_, mut rev) = pm
                        .execute_change(Change::GrantFencing {
                            partition: PartitionId(pid),
                            operation: op,
                            source_epoch,
                        })
                        .await?;

                    // Step 3: Optionally wait for target PS pre-open two-store fencing & Ready.
                    let waited_ready = if args.wait {
                        let (_, ready_rev) = pm
                            .wait_route_ready(pid, target.id, target_epoch, args.timeout_secs)
                            .await?;
                        rev = ready_rev;
                        Some(true)
                    } else {
                        None
                    };
                    emit_result(
                        output,
                        &ActionResultJson {
                            action: "failover-auto",
                            partition_id: pid,
                            revision: rev,
                            target_server_id: Some(target.id),
                            target_epoch: Some(target_epoch),
                            operation: Some(op),
                            waited_ready,
                        },
                    )
                }
            }
        }
    }
}

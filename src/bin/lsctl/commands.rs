//! lsctl command orchestration and StreamManager/Kafka operations.

use std::time::{Duration, Instant};

use clap::CommandFactory;
use client::StreamClient;
use common::errors::StorageError;
use common::types::{
    ExtentId, ExtentInfo, IsolateMode, NodeDetail, NodeState, RepairOutcome, StreamId,
};
use protocol_kafka::admin_client::KafkaAdminClient;

use super::cli::{BindingAction, Cli, Commands, DescribeResource, OutputFormat, RepairResource};
use super::output::{
    IsolateWaitJson, StreamDescribeJson, print_extent_detail, print_node_detail,
    print_node_list_table, print_repair_results_table, print_stream_table, print_transitions_table,
    to_extent_json,
};
use super::partition;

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
        match StreamClient::connect(addr, connect_timeout, timeout).await {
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

async fn resolve_stream_and_describe(
    client: &StreamClient,
    stream: &str,
    count: u32,
) -> Result<(StreamId, Vec<ExtentInfo>), StorageError> {
    if let Ok(id) = stream.parse::<u32>() {
        let extents = client
            .describe_stream(StreamId(id), count, client.request_timeout())
            .await?;
        Ok((StreamId(id), extents))
    } else {
        client.describe_stream_by_name(stream, count).await
    }
}

fn is_node_fully_drained(node: &NodeDetail) -> bool {
    node.is_drain_complete()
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

pub(crate) async fn run(cli: Cli) -> Result<(), String> {
    let timeout = Duration::from_millis(cli.timeout_ms.max(100));
    if let Commands::Completions { shell } = cli.command {
        let mut command = Cli::command();
        clap_complete::generate(shell, &mut command, "lsctl", &mut std::io::stdout());
        return Ok(());
    }
    if let Commands::Binding { action } = cli.command {
        return run_binding_command(&cli.broker_addr, timeout, cli.output, action).await;
    }
    if let Commands::Partition { action } = cli.command {
        return partition::run_partition_command(&cli.pm_addr, timeout, cli.output, action).await;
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
                .isolate_node(&target, mode)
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
                    OutputFormat::Table => print_node_detail(&isolate_res),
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
                            "waiting for {} ({}): state={} drain_mode={} active_primaries={} active_secondaries={} unflushed_sealed_s3={} at_risk={} drain_safe={}",
                            node.node_id,
                            node.addr,
                            node.state,
                            node.drain_mode
                                .map(|m| m.to_string())
                                .unwrap_or_else(|| "-".to_string()),
                            node.active_primary_count,
                            node.active_secondary_count,
                            node.unflushed_immutable_s3_count,
                            node.at_risk_immutable_s3_count,
                            node.drain_safe
                        );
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
                    print_node_detail(&isolate_res);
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
        Commands::Repair { resource } => match resource {
            RepairResource::Stream(args) => {
                if args.all && args.stream.is_some() {
                    return Err("cannot specify both `<stream>` and `--all`".to_string());
                }
                if !args.all && args.stream.is_none() {
                    return Err("must specify `<stream>` or `--all`".to_string());
                }
                if !args.dry_run && !args.accept_data_loss {
                    return Err(
                        "refusing destructive stream repair without `--accept-data-loss`; \
                         run with `--dry-run` first to inspect impact"
                            .to_string(),
                    );
                }
                let (stream_id, stream_name) = match args.stream.as_deref() {
                    Some(raw) => match raw.parse::<u32>() {
                        Ok(id) if id > 0 => (StreamId(id), None),
                        _ => (StreamId(0), Some(raw)),
                    },
                    None => (StreamId(0), None),
                };
                let results = client
                    .repair_stream(
                        stream_id,
                        stream_name,
                        args.all,
                        args.dry_run,
                        args.accept_data_loss,
                        client.default_repair_timeout(),
                    )
                    .await
                    .map_err(|e| format!("repair stream failed: {e}"))?;

                match cli.output {
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            serde_json::to_string_pretty(&results).map_err(|e| e.to_string())?
                        );
                    }
                    OutputFormat::Table => print_repair_results_table(&results, args.dry_run),
                }

                let failed_count = results
                    .iter()
                    .filter(|r| r.outcome == RepairOutcome::Failed)
                    .count();
                if failed_count > 0 {
                    return Err(format!("{failed_count} stream(s) failed repair"));
                }
            }
        },
        Commands::Binding { .. } | Commands::Partition { .. } | Commands::Completions { .. } => {
            unreachable!("handled before connecting to StreamManager")
        }
    }

    Ok(())
}

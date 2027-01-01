use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use partition_client::PartitionKey;
use partition_client::control::Directory;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

use crate::SqsContext;

#[cfg(test)]
mod tests;

pub(super) async fn monitor(broker: &BrokerContext, ctx: &Arc<SqsContext>) {
    let mut provision = ctx.config.provision;
    let wall = SystemTime::now();
    let start = Instant::now();
    let mut previous = None;
    loop {
        let probe = check_dependencies(broker, ctx, provision);
        let result = if !clock_ok(wall, start.elapsed(), SystemTime::now()) {
            Err("clock drift")
        } else {
            timeout(Duration::from_secs(5), probe)
                .await
                .unwrap_or(Err("probe timeout"))
        };
        if previous != Some(result) {
            match result {
                Ok(()) => log::info!("SQS ready"),
                Err(reason) => log::warn!("SQS not ready: {reason}"),
            }
            ctx.set_ready(result.is_ok());
            previous = Some(result);
        }
        if result.is_ok() {
            provision = false;
            sleep(Duration::from_secs(2)).await;
        } else {
            sleep(Duration::from_millis(500)).await;
        }
    }
}

fn clock_ok(base: SystemTime, elapsed: Duration, now: SystemTime) -> bool {
    base >= UNIX_EPOCH
        && now
            .duration_since(base)
            .is_ok_and(|wall| wall.abs_diff(elapsed) <= Duration::from_millis(250))
}

async fn check_dependencies(
    broker: &BrokerContext,
    ctx: &Arc<SqsContext>,
    provision: bool,
) -> Result<(), &'static str> {
    broker
        .log_manager
        .cluster_client()
        .ping_sm()
        .await
        .map_err(|_| "SM unavailable")?;
    let directory = broker
        .partition_managers()
        .directory()
        .await
        .map_err(|_| "PM unavailable")?;
    let server = broker.partition_identity();
    let active = broker.hosted_status();
    // Zero local ranges is healthy: only routes assigned to this PS require a local grant.
    if directory.map.servers.get(&server.id) != Some(server)
        || directory.map.routes.values().any(|a| {
            a.server_id == server.id
                && (a.incarnation != server.incarnation
                    || !active.contains(&(a.range.id.0, a.epoch)))
        })
    {
        return Err("PS registration or serving grant mismatch");
    }
    let mut keys = probe_keys(&directory, ctx.config.table)?.into_iter();
    let mut probes = JoinSet::new();
    loop {
        while probes.len() < 8
            && let Some(key) = keys.next()
        {
            let ctx = ctx.clone();
            probes.spawn(async move { ctx.probe_range(key, provision).await });
        }
        match probes.join_next().await {
            None => return Ok(()),
            Some(Ok(Ok(()))) => {}
            _ => return Err("range sentinel probe failed"),
        }
    }
}

/// Probe the inclusive lower bound of every range, including namespace zero.
/// Distinguish missing configured tables from temporarily pending routes and
/// reject holes, overlaps and stale assignments before any sentinel writes.
fn probe_keys(directory: &Directory, table: u32) -> Result<Vec<PartitionKey>, &'static str> {
    let map = &directory.map;
    let specs = map.tables.get(&table).ok_or("missing SQS table")?;
    let mut keys = Vec::with_capacity(specs.len());
    let mut next = None;
    for spec in specs {
        let range = &spec.range;
        if range.table.0 != table
            || range.validate().is_err()
            || range.lower.as_ref() != next
            || (!keys.is_empty() && next.is_none())
        {
            return Err("invalid SQS table layout");
        }
        let route = match map.routes.get(&range.id.0) {
            Some(route) => route,
            None if directory.pending.contains_key(&range.id.0)
                || directory.transfers.contains_key(&range.id.0) =>
            {
                return Err("pending SQS range assignment");
            }
            None => return Err("unpublished SQS range"),
        };
        if route.range != *range
            || route.generation != spec.generation
            || route.epoch == 0
            || !map
                .servers
                .get(&route.server_id)
                .is_some_and(|server| server.incarnation == route.incarnation)
        {
            return Err("stale SQS range assignment");
        }
        keys.push(
            range
                .lower
                .clone()
                .unwrap_or_else(|| PartitionKey::new(0, "")),
        );
        next = range.upper.as_ref();
    }
    if keys.is_empty() || next.is_some() {
        return Err("incomplete SQS table coverage");
    }
    Ok(keys)
}

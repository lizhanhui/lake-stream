use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_kv::PartitionKey;
use broker_kv::control::PartitionMap;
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
        }
        sleep(Duration::from_secs(2)).await;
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
    let Some(partition) = &broker.config.partition else {
        return ctx
            .probe(provision)
            .await
            .map_err(|_| "local sentinel probe failed");
    };
    let map = partition
        .managers
        .directory()
        .await
        .map_err(|_| "PM unavailable")?
        .map;
    if let Some(host) = &partition.host {
        let active = broker.hosted_status();
        if map.servers.get(&host.server.id) != Some(&host.server)
            || map.routes.values().any(|a| {
                a.server_id == host.server.id
                    && (a.incarnation != host.server.incarnation
                        || !active.contains(&(a.range.id.0, a.epoch)))
            })
        {
            return Err("PS registration or serving grant mismatch");
        }
    }
    let mut keys = probe_keys(&map, ctx.config.table)?.into_iter();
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
/// Reject holes, overlaps and provisional routes before any sentinel writes.
fn probe_keys(map: &PartitionMap, table: u32) -> Result<Vec<PartitionKey>, &'static str> {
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
        let route = map.routes.get(&range.id.0).ok_or("unpublished SQS range")?;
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
